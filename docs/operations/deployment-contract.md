# Deployment contract

This repository provides the Clyote product: `deploy/Dockerfile`, the `clyote` binary built from it, and this contract. It does not provide the infrastructure that runs an image.

A deployment repository provides everything outside the image: cloud infrastructure, service identities, schedules, the values that name buckets, secrets and paths, and the promotion of an image digest to each environment. This document states what a deployment must set and what the runtime reads, so that someone who has not seen the Terraform can deploy Clyote.

Citations of the form `gcp/<file>:<line>` point into the reference Terraform module, the `gcp/` directory of the deployment repository (`clyote-deploy`). Citations of any other path point into this repository.

## Image

Build the runtime image with the `runtime` target:

```sh
docker build --file deploy/Dockerfile --target runtime .
```

Docker builds the final `runtime` stage by default. The image runs as `clyote` (UID and GID 65532). Its entrypoint starts `tini` as PID 1 to forward signals and reap children. The image has no shell ([release image](release-image.md#image-contents)).

`CLYOTE_FEATURES` replaces the default features of the `clyote` package when set; without it the image has every command, source and destination (the default features and `duckdb`), which is what the release image is. A list leaves out whatever it does not name: `--build-arg CLYOTE_FEATURES=full,http,gcs` builds an image with no local directory destination, no Secret Manager references and no OTLP export. One list serves every command: a list without `full` leaves out the commands it does not name, so a list that must keep the operator commands names `full` or `ops`. See [build features](build-features.md).

The image does not carry pipeline configuration. A deployment supplies the Pipeline document at runtime, as a bundle under `_clyote/config/` of a `gs://`, `s3://` or `az://` bucket, or from a mounted configuration root (`CLYOTE_CONFIG_DIR`, defaulting to `~/.clyote`), whose `config/` bundle mirrors `_clyote/config/`. See [external configuration](clyote-config-outside-image.md). The image digest pins the binaries and the official manifests, not the pipeline. `s3://` and `az://` bundles are experimental: they were tried only against emulators.

Reference the image by digest, never by a mutable tag: `<registry path>@sha256:<64 lowercase hex digits>`. Every deployment follows this rule. The reference Terraform module of the deployment repository rejects any other form (`gcp/variables.tf:46-53`; that repository is not this one, so this repository cannot check the line). [`deploy/resolve-image.sh`](../../deploy/resolve-image.sh) turns a release tag into such a reference, verifies its signature with the identity the release workflow signs with, and can copy the image to a registry of your own ([resolve a release image](#resolve-a-release-image)).

The image contains one executable, `clyote`, in `/usr/local/bin/`, and its entrypoint starts it. `transform`, `enrich`, `ops` and `mcp` are arguments of it (see [scheduled stages](#scheduled-transform-and-enrich-jobs)). See [release image contents](release-image.md).

### Resolve a release image

```sh
deploy/resolve-image.sh 0.1.0                                 # prints ghcr.io/clyote/clyote@sha256:<digest>, after cosign verify
deploy/resolve-image.sh --mirror <registry>/<path> 0.1.0      # copies the verified digest, prints the mirrored reference
```

The script is an example that was not run (see its header). It needs `docker` (for `buildx imagetools`), `cosign` v2 and, for `--mirror`, `docker` with a login to the target registry. It prints one line to standard output and every message to standard error, so `IMAGE=$(deploy/resolve-image.sh 0.1.0)` is the reference to put in a manifest. The digest it prints is the one that `cosign verify` accepted; it never prints a reference it did not verify. For a fork or a mirror of the release, set `CLYOTE_IMAGE_REPOSITORY=<owner>/<name>` (the image path, default `clyote/clyote`) and `CLYOTE_SOURCE_REPOSITORY=<owner>/<name>` (the GitHub repository whose `release.yml` signed the image, default `clyote/clyote`, from which the signature identity is built) for the script. They are read by the script, not by `clyote`, so they are not in the table below.

### Scheduled transform and enrich jobs

A step runs as its own job with `clyote run pipeline PIPELINE.transform` or `PIPELINE.enrich --with-enrich` ([One job or three](transform.md#one-job-or-three)), and one stage with `clyote run pipeline PIPELINE.STAGE` (with `--with-enrich` for an enrich stage). It takes the same document and flags as `clyote run pipeline` (the pipeline, `--idempotency-key`, `--json`), exits with the same codes, and is scheduled the same way: one Job or CronJob execution is one run. The container runs the same executable, with the command as its arguments:

- the image's own entrypoint starts `clyote`, so the arguments start with `run`: they are `args` in Kubernetes and in Cloud Run, and follow the image name with `docker run <image> run <pipeline>.<id> ...`. A definition that sets `command` replaces the entrypoint and must name `/usr/bin/tini -- /usr/local/bin/clyote`;
- the pipeline of a stage is a file path, not a bucket address: the `gs://` and `CLYOTE_PIPELINE_CONFIG_SHA256` forms of the Cloud Run Job example for `clyote run pipeline` are not shown for stages, and the document is a file in the image or in a mounted volume (read from the argument types, not run);
- the stage reads what the extractor committed, so run it after the extractor. Chain the two in your orchestrator (see [Orchestrators](orchestrators.md)) with one idempotency key, or put them on separate schedules, each with its own;
- `clyote enrich` calls the model with the job's Application Default Credentials (see [`clyote enrich`](enrich.md#the-model)), so the job's service account needs access to the model, and it needs `CLYOTE_TOKEN_LEDGER` when `CLYOTE_TOKEN_LIMIT` is set.

Examples, both **not run**: [`deploy/gcp/cloud-run-job-stages.yaml`](../../deploy/gcp/cloud-run-job-stages.yaml) (three Cloud Run Jobs, one for each step) and [`deploy/gcp/gke-cronjob-stages.yaml`](../../deploy/gcp/gke-cronjob-stages.yaml) (two Kubernetes CronJobs).

## Invocation

A Job runs one batch:

```sh
clyote run pipeline <path> [--max-runs <n>]
```

`--max-runs` takes 1 to 1000 and defaults to 1 (`cli/extract/src/commands/run.rs:77-78`). A larger value lets one Job execution chain runs, each leaving windows for the next. Terraform passes the flag only when its value is above 1 (`gcp/variables.tf:348-352`). The path is the deployment's Pipeline document (which holds its source and destination blocks): a `gs://`, `s3://` or `az://` bundle address or a file under the mounted configuration directory.

A Service serves runs over HTTP:

```sh
clyote serve pipeline <path> --port 8080
```

`serve` binds `127.0.0.1` locally or `0.0.0.0` in Cloud Run by default, and listens on port 8080 by default; `--port 0` lets the system choose, and once the socket is bound `serve` logs one `clyote_serve_listening` event with its `address` and `port`, the place to read a chosen port. Non-loopback binds, including the Cloud Run default, require a configured serve token of at least 32 bytes; Cloud Run IAM alone does not satisfy this check, and a shorter token stops the start with `CLY-SERVE-AUTH-TOKEN-TOO-SHORT` and exit code 2. A run starts with `POST /run`. A local `serve` without a token answers `403` (`origin_refused`) to a request with an `Origin` header, so a web page open in a browser on the same machine starts no run. It also answers `403` (`host_refused`) to a `GET` whose `Host` is neither `localhost` nor an IP address: to read `/status` under another name, set a token. `/healthz`, `/readyz` and `POST` requests are answered under any name. The caller sends the token as `X-Clyote-Token: <token>`, or as `Authorization: Bearer <token>`. Behind Cloud Run IAM the `Authorization` header holds the caller's Google identity token with its signature removed, so a caller there sends the token in `X-Clyote-Token` (the name is set by `CLYOTE_SERVE_AUTH_HEADER`). A request passes when either header holds the current or the previous token. A refused request is answered `401` with `WWW-Authenticate: Bearer`, and logs one `clyote_serve_unauthorized` warning that names the route and no credential. `POST /pubsub` and `clyote serve pipeline --rules`'s `POST /commit` stay behind the token, and Pub/Sub push and Eventarc cannot send it, so those routes are not usable behind the token until Google identity-token verification is added. A Cloud Run Job has no HTTP endpoint and is protected by IAM on the Job alone. What each caller sends is in [Cloud Run scheduling](cloud-run-scheduling.md#who-sends-what).

A Pipeline cannot read a serve token, in its `source` or `destination` block either: a secret given as `env:` naming `CLYOTE_SERVE_AUTH_TOKEN`, `CLYOTE_SERVE_AUTH_PREVIOUS_TOKEN` or the `_SHA256` variable of either is refused at validation: `CLY-SECRET-ENV-RESERVED` for a Pipeline's `secrets` map and for an Iceberg catalog `credentials_ref`, and, at any other place a reference is resolved, a generic secret failure (the reference is treated as malformed and the value is never read). `clyote serve pipeline` and the companion launchers also remove the serve token and header variables from the environment of every child they start.

A token is at least 32 bytes of printable ASCII with no space or newline. Generate it with `openssl rand -base64 32 | tr -d '\n'` and store it without a trailing newline: a token with a trailing newline, a space or a control byte stops the start with `CLY-SERVE-AUTH-TOKEN-MALFORMED` (HTTP libraries trim a header value, so such a token could never match). When you store it in a secret manager, add the version without a newline, for example `... | tr -d '\n' | gcloud secrets versions add NAME --data-file=-`. The 32-byte minimum bounds the length of a token, not its randomness: a long, guessable value passes the check. `clyote serve pipeline` and `clyote serve pipeline --rules` speak plain HTTP and rely on the platform in front of them (Cloud Run, a load balancer, a service mesh) for TLS; do not expose either on a network you do not control.

**Serve token as a digest.** The server can hold the SHA-256 digest of the token instead of the token, so the process, its environment and its secret store never hold the value a caller sends. Print the digest offline with `printf %s "$TOKEN" | clyote serve token-digest` (or pipe the token from the secret store); the command reads the token on standard input only, drops one trailing newline, applies the checks a plaintext token passes (at least 32 bytes of printable ASCII, no space), prints `sha256:` and 64 lowercase hex digits, and never prints the token or takes it as an argument. Give the output unchanged in `CLYOTE_SERVE_AUTH_TOKEN_SHA256`, and the previous token's digest in `CLYOTE_SERVE_AUTH_PREVIOUS_TOKEN_SHA256`. The service hashes every presented token with SHA-256 and compares digests in constant time, so callers send the token exactly as before, and the digest string itself is refused as a credential. Each of the current and the previous slot takes the token or the digest, not both: both stop the start with `CLY-SERVE-AUTH-TOKEN-AND-DIGEST`, and a digest that is not `sha256:` followed by 64 lowercase hex digits stops it with `CLY-SERVE-AUTH-DIGEST-MALFORMED` (exit code 2 for both). A digest counts as a configured token: a non-loopback bind is accepted with a digest and refused with neither. Rotation is the same as with tokens, and the two forms may be mixed, for example a digest for the previous token while the current one is still plaintext. The digest is SHA-256 of a high-entropy token, 32 or more random bytes such as `openssl rand -base64 32`. It is not a password hash and is not meant for human-chosen passwords: a short or guessable token can be recovered from its digest by guessing.

**Post-quantum posture.** Outbound TLS from `clyote`, `clyote ops`, the transform stages and `clyote enrich` uses rustls with the aws-lc-rs provider, and offers the hybrid X25519MLKEM768 key exchange first. Whether a recorded session is protected depends on the peer negotiating that group. Certificate signatures and token signatures are classical, and the peer chooses them: Google for its credentials, and Sigstore for release signatures. Digests and symmetric secrets need no migration. On the inbound side, the serve token and its SHA-256 digest are symmetric material and need no migration either. `clyote serve pipeline` and `clyote serve pipeline --rules` speak plain HTTP, so whether a recorded inbound session protects the bearer token depends on the TLS key exchange of the platform in front of them. A digest protects the token at rest on the server, not in transit, and rotation bounds the value of a captured token.

`serve` takes the Pipeline document (`clyote serve pipeline <pipeline document> --port 8080`) or a multi-pipeline serve project (`clyote serve project <file>`). Its `run` child receives the same single Pipeline document, so the service starts only with a configuration every request can run.

The Service also answers `GET /healthz` (liveness, no checks) and `GET /readyz` (readiness and the startup probe: the configuration, the secret references and the control store) without an application credential, from a pool and a connection reserve of their own that a saturated service still has. Its socket timeouts and connection limits are in [Cloud Run scheduling](cloud-run-scheduling.md#server-timeouts-and-limits); probe settings are in [Cloud Run scheduling](cloud-run-scheduling.md#health-probes).

Exit code 2 means the run could not start from its input (`cli/extract/tests/exit_codes.rs:2-3`). The refusals named in this document exit 2: `control_bucket_invalid` (`cli/extract/src/commands/run.rs:359-360`), `CLY-RUN-PIPELINE-CONFIG-MISMATCH` (`cli/extract/src/commands/run.rs:368-369`), and the `serve` start checks for the control bucket and the pipeline pin (`cli/extract/src/commands/serve.rs:183-184`, `cli/extract/src/commands/serve.rs:190-191`). Exit code 3 means a started run failed.

Cloud Run tuning, reference values only. The product does not enforce these; they are Cloud Run settings from `gcp/variables.tf`:

- Job: 1 vCPU, 1Gi memory, timeout 3600 s, `max_retries = 0` (`gcp/variables.tf:163`, `:169`, `:175`, `:332`).
- Service: concurrency 1, minimum instances 0, maximum instances 20, timeout 3600 s (`gcp/variables.tf:379-383`); 1 vCPU and 1Gi memory (`gcp/variables.tf:197`, `:203`).

- Derived Service, the one that takes Pub/Sub pushes at `POST /pubsub` (recommended, inferred, not measured on derived): concurrency 1 and maximum instances 1. Maximum instances 2 or more let two instances run the same pipeline at once. In a trial on Cloud Run, a derived service with maximum instances 2 collided with its own three pushes: it answered `502 pipeline_active`, and once `502 commit_failed`, and Pub/Sub redelivered and acknowledged every message. A service with concurrency 1 and maximum instances 1 took two simultaneous requests in the same trial by queueing the second in Cloud Run, with no error; that service was the extract cadence service, so the effect on derived is inferred from it. Keep the extract Service at the reference values above.

### Webhook listener (experimental)

A pipeline whose manifest declares a stream with `streaming.form: webhook` receives its records as requests that a sender posts to a listener inside the run. The form is experimental and its delivery is at least once: the full rules, the manifest keys and the answers are in [Webhook streams](../reference/streaming-webhooks.md).

```sh
clyote serve pipeline <pipeline document> --port 8080 \
  --webhook-bind 127.0.0.1 --webhook-port 9000
```

- `--webhook-port` is required for such a pipeline and has no default; without it `clyote serve pipeline` stops with `CLY-SERVE-WEBHOOK-PORT-REQUIRED` and `clyote run pipeline` with `CLY-RUN-WEBHOOK-NOT-CONFIGURED`. `clyote serve pipeline` also refuses port `0` (`CLY-SERVE-WEBHOOK-PORT-REQUIRED`) and `--max-active-runs` above 1 (`CLY-SERVE-WEBHOOK-ACTIVE-RUNS`), and it stops, instead of restarting for ever, when the listener's run cannot start or fails 10 times in a row (`CLY-SERVE-WEBHOOK-STOPPED`, exit code 2 or 3). `--webhook-bind` defaults to `127.0.0.1`. Binding any other address, `0.0.0.0` included, is a deliberate setting, and the listener then needs the network controls any public endpoint needs.
- The webhook port is separate from the serve port. The webhook listener serves only the paths the manifest declares and authenticates every request with the sender's signature or token; the serve token does not apply to it, and the sender never needs it. The serve routes stay behind the serve token and are not reachable on the webhook port.
- The listener speaks plain HTTP. TLS is terminated in front of it by a reverse proxy or load balancer, which reaches the listener on loopback or on a private address. Clyote has no server-side TLS stack.
- The service starts one `clyote run pipeline` for the pipeline and starts it again when it ends, waiting up to 30 seconds between failed starts. A run that exits because it could not start is not started again. That run holds one of the service's run slots (`--max-active-runs`) while it lives, so with the default of one slot `POST /run` answers `503 service_busy`. Between restarts the webhook port refuses connections and the sender posts again.
- `GET /webhooks`, behind the serve token like `/status`, reports the address, port and paths, whether the run is up and how many times it was started again. The run logs `clyote_webhook_listening` once and `clyote_webhook_counters` every 30 seconds; the service forwards both. The counters hold counts only, never a body, a header or a secret.
- A serve project (`serve project`) does not host webhook pipelines. Run one `clyote serve pipeline` per webhook pipeline.
- A sender signs with a secret that the Pipeline supplies by reference in `source.secrets`, like any other secret in this contract. The MCP server has no tool that opens a listener.

Cloud Run bills CPU and may stop an instance with no request in flight, which does not suit a listener that must be up between requests. Keep a webhook pipeline on a platform that keeps the process running (a VM, a Kubernetes Deployment) and put the TLS proxy in front of it.

## Environment variables

Each product has one prefix: `CLYOTE_` for `clyote` and `clyote ops`, `CLYOTE_TRANSFORM_` for the transform stages, `CLYOTE_ENRICH_` for `clyote enrich`. A variable the shared runtime reads (`CLYOTE_PIPELINE_CONFIG_SHA256`, `CLYOTE_INSTANCE_MEMORY_BYTES`, `CLYOTE_DEDUP_SPILL_DIR`, `CLYOTE_DEDUP_SPILL_MAX_BYTES`, `CLYOTE_LOCAL_SECRETS_FILE`) has the `CLYOTE_` prefix in every command.

The product reads the runtime variables. The hook variables exist for tests and image builds; a production deployment must not set them.

### Runtime variables

| Variable | Read at | Required | Meaning |
| --- | --- | --- | --- |
| `CLYOTE_CONTROL_BUCKET` | `cli/extract/src/commands/run.rs:341`, `cli/extract/src/commands/composition.rs`, `cli/extract/src/commands/serve.rs:179`, `cli/extract/src/commands/serve.rs:408`, `cli/extract/src/commands/destination.rs:810`, `providers/gcp/secret-manager/src/secret_manager/rotation.rs:160` | Yes for BigQuery destinations. GCS destinations ignore it. | Bucket that holds run control state for destinations that need one. It must be a valid GCS bucket name (`providers/gcp/bigquery/src/bigquery_run.rs:60-70`). A BigQuery or Databricks run with neither the variable nor a `control` block in the destination exits 2 with `CLY-CONTROL-PLACE-REQUIRED`, and with a value that is not a bucket name it exits 2 with `control_bucket_invalid` (`cli/extract/src/commands/run.rs:359`), and `serve` refuses to start (`cli/extract/src/commands/serve.rs:176-185`). A GCS destination keeps run state in its own data bucket (`cli/extract/src/commands/run.rs:352-357`). It is also the fallback for `CLYOTE_OAUTH_COORDINATION_BUCKET`. |
| `CLYOTE_OAUTH_COORDINATION_BUCKET` | `providers/gcp/secret-manager/src/secret_manager/rotation.rs:159` | Yes for a source that rotates a refresh token, unless `CLYOTE_CONTROL_BUCKET` is set and serves as the fallback. | Bucket for credential-scoped OAuth guards under `oauth-rotations/`. It must be 3 to 222 characters from `a-z`, `0-9`, `_`, `.` and `-` (`providers/gcp/secret-manager/src/secret_manager/rotation.rs:162-168`). The product reads it when it first claims a rotating secret (`providers/gcp/secret-manager/src/secret_manager.rs:137-142`). Every pipeline that uses the same rotating secret must use the same bucket (`gcp/variables.tf:154-155`). The reference module sets it to `oauth_coordination_bucket`, which defaults to the destination bucket (`gcp/variables.tf:244`, `:345-346`). |
| `CLYOTE_PIPELINE_CONFIG_SHA256` | `cli/extract/src/commands/mod.rs:209` | No. Unset means no check. | The configuration pin: the expected SHA-256 of the pipeline document, 64 hex digits, compared case-insensitively with `report.pipeline_sha256` (`cli/extract/src/commands/mod.rs:212-218`). A mismatch, or a value that is not 64 hex digits, makes `run` print `CLY-RUN-PIPELINE-CONFIG-MISMATCH` and exit 2 (`cli/extract/src/commands/run.rs:364-370`). It makes `serve` exit 2 before it starts (`cli/extract/src/commands/serve.rs:186-192`). See [Configuration pin](#configuration-pin). |
| `CLYOTE_MANIFEST_SHA256` | `cli/extract/src/commands/config_snapshot.rs` | No. Unset means no check. | Pins the exact bytes of the source manifest read with the Pipeline, with a 64-digit SHA-256; a mismatch stops the run or service. See [External configuration](clyote-config-outside-image.md). |
| `CLYOTE_ENRICH_MCP_PIPELINE_SHA256` | `cli/mcp/src/tools/run.rs` | Yes, to run a `clyote enrich` Pipeline through the MCP server. Unset means the tool refuses the run. | The operator-approved SHA-256 of the `clyote enrich` Pipeline document, 64 hex digits. The MCP server passes it to the tool only when it starts with `--pass-env CLYOTE_ENRICH_MCP_PIPELINE_SHA256`. The Pipeline sets the model pricing used to estimate spend, so a Pipeline with another digest is refused. See [MCP](mcp.md). |
| `CLYOTE_INSTANCE_MEMORY_BYTES` | `core/runtime/src/resources.rs:22` (`instance_limits`, read by `limits`), `core/runtime/src/resources.rs:79` (`child_environment`), `cli/extract/src/commands/serve.rs:530` (set on each `run` child of `serve`) | No. Unset means `resources.instance_memory_bytes` of [`settings.yaml`](#shared-settings-settingsyaml) or the cgroup files decide, and without a limit the core defaults apply. | The memory of the instance this process runs in, in decimal bytes, from 64 MiB to 1 TiB. Any other value is ignored, and one that is not a whole number, such as `2Gi`, logs one WARNING. It sets the run budget, the dedup buffer and the DuckDB defaults (see [Resource controls](memory-sizing.md#resource-controls)). Without it the process reads `/sys/fs/cgroup/memory.max` (v2), then `/sys/fs/cgroup/memory/memory.limit_in_bytes` (v1); `max`, an unlimited value and a value at or above the host memory count as no limit (`core/runtime/src/resources.rs:54`). An explicit `--memory-limit-bytes` still wins. `serve` sets it on each child to that child's share, so set it on `serve` only when the cgroup files do not show the instance's memory. |
| `CLYOTE_DEDUP_SPILL_DIR` | `core/runtime/src/resources.rs:130` (`dedup_spill`), passed to the sink in `core/runtime/src/object.rs:142` | No. Unset or empty means `resources.dedup_spill_dir` of [`settings.yaml`](#shared-settings-settingsyaml), else the system's temporary directory, when the process can write there; when it cannot, the deduplicating modes merge in memory. A destination with `incremental_merge: true` merges in memory unless the variable is set, because that merge is not a spill merge. | An existing absolute directory on local storage where `append_deduped` and `overwrite_deduped` spill their merge (an external sort), so a run whose buffered rows and committed view pass the dedup buffer merges instead of being refused, with the same rows in the same order. `clyote run pipeline` and `clyote run pipeline --with-enrich` also keep the rows they read, and the rows of each output before it commits, in spool files there (`clyote-spool-<digest>-<pid>-<n>`). Each run creates its own subdirectory, `clyote-dedup-<digest of run and attempt ids>-<pid>-<n>`, mode `0700`, with files `0600`, and removes it on success, failure and cancellation; a process killed by a signal leaves it behind. The files hold record contents (row data), never secrets, and nothing else is written there. It is a runtime setting: it is not part of the Pipeline, its identity, or the output identity. A missing, relative or unwritable directory that the variable names fails the run with `CLY-EXECUTION-DEDUP-SPILL-UNUSABLE` when the run builds its destination sink, and nothing is published. On Cloud Run the local filesystem is memory unless a volume is mounted, so point it at a mounted volume. Children of `serve` inherit it, and each run spills under its own subdirectory. See [Dedup ceiling](memory-sizing.md#dedup-ceiling-product-decision). |
| `CLYOTE_DEDUP_SPILL_MAX_BYTES` | `core/runtime/src/resources.rs:133` (`dedup_spill`) | No. Unset or empty means a quarter of the instance memory when it is known (see `CLYOTE_INSTANCE_MEMORY_BYTES`), at most 1 GiB, and 1 GiB when it is not: a spill directory may be backed by the instance's memory, as Cloud Run's local filesystem is. It also bounds the spill under the default directory. | The most bytes one run's spill files may hold at once, in decimal bytes. Spill files that would pass it fail the run with `CLY-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED`, nothing is published, and the files are removed. A value that is not a positive integer fails the run with `CLY-EXECUTION-DEDUP-SPILL-UNUSABLE`. With `serve pipeline --max-active-runs N` the disk can hold N times this figure. |
| `CLYOTE_TOKEN_LIMIT` | `cli/enrich/src/ledger.rs` (`GlobalConfig::from_env`) | No. Unset means no installation total. | The most input plus output tokens that every Pipeline run by `clyote enrich` in this installation may spend, in a positive integer. A value that is not one stops `clyote run pipeline --with-enrich` before it starts (`ENR-TOKEN-LEDGER-INVALID`, exit code 2). It needs `CLYOTE_TOKEN_LEDGER` (`ENR-TOKEN-LEDGER-REQUIRED`). A call that would pass it is not made, and the run ends with exit code 0 and the status `limit_reached`. See [Token limits](enrich.md#token-limits). |
| `CLYOTE_TOKEN_LIMIT_PERIOD` | `cli/enrich/src/ledger.rs` | No. Unset means the total never restarts. | `day` or `month`, UTC: the period after which the installation total starts again from zero. Any other value is `ENR-TOKEN-LEDGER-INVALID`. |
| `CLYOTE_TOKEN_LEDGER` | `cli/enrich/src/ledger.rs` | Yes when `CLYOTE_TOKEN_LIMIT` is set. | Where the running total lives: an absolute directory, or a `gs://`, `s3://`, `az://` or `postgres://` address ([Where the ledger lives](enrich.md#where-the-ledger-lives)). Every Pipeline that shares the limit uses the same value. When the ledger cannot be read or written no call is made (`ENR-TOKEN-LEDGER-UNREACHABLE`, exit code 3). `clyote enrich release budget --entry ID` takes back the reservations of a run that died. `clyote mcp` passes the token variables, when set in its own environment, to every `clyote enrich` it starts. |
| `CLYOTE_TOKEN_LEDGER_USERNAME` | `cli/enrich/src/ledger.rs` | Yes for a `postgres://` ledger. | The database user of the ledger. |
| `CLYOTE_TOKEN_LEDGER_SECRET` | `cli/enrich/src/ledger.rs` | Yes for a `postgres://` ledger. | A secret reference to the password of that user, such as `env:LEDGER_PASSWORD`. Never the password itself. |
| `CLYOTE_TOKEN_LEDGER_SCHEMA` | `cli/enrich/src/ledger.rs` | No. Unset means `clyote`. | The PostgreSQL schema of the ledger's table. |
| `CLYOTE_TOKEN_LEDGER_SSL_MODE` | `cli/enrich/src/ledger.rs` | No. Unset means `verify-full`. | `verify-full`, or `disable` for a server on the same machine only. |
| `CLYOTE_TRACEPARENT` | `cli/extract/src/commands/telemetry/trace_context.rs` (`CHILD_TRACEPARENT`) | No. Set by `clyote serve pipeline` and `clyote mcp` for the child process of one run, and by `clyote run pipeline` for each of its stages. A scheduler may set it on several tasks to put them in [one trace](orchestrators.md#one-trace-for-the-three-tasks). | The W3C `traceparent` of the parent span, whose trace the process continues. Read strictly (version 00, lowercase hex, exact lengths, non-zero ids); a malformed value is ignored. Never sent to a source API. |
| `CLYOTE_TRACESTATE` | `cli/extract/src/commands/telemetry/trace_context.rs` (`CHILD_TRACESTATE`) | No. Set together with `CLYOTE_TRACEPARENT`. | The W3C `tracestate` that goes with it, passed through unchanged when `CLYOTE_TRACEPARENT` is valid. |
| `CLYOTE_CANDIDATE_ON_STDIN` | `core/runtime/src/companion.rs` (`output_with_candidate`) | No. Set by `clyote` for the check of a stage it has not written yet; never set by an operator. | `1` when the documents to check come on standard input: the child reads them from there in place of the files. |
| `CLYOTE_SOURCES_URL` | `cli/extract/src/commands/source_pull.rs` | No. Unset or empty means the `main` branch of the public repository `clyote/clyote-sources`. | The base URL that `clyote create pipeline`, `show source` and `list sources` read `index.json` and the published manifest files from: a mirror, over `https://` (plain `http://` only for a mirror on this machine). Every file is checked against its SHA-256 in the index. `validate`, `sample`, `check`, `run` and `publish config` read it too, when a published version a Pipeline names is not in the project; `serve` never does. |
| `CLYOTE_SOURCES_DOWNLOAD` | `cli/extract/src/commands/official.rs` | No. Unset means a command may download a published manifest the project lacks. | The value `off` stops every download a Pipeline would cause: a missing version is refused (`CLY-SOURCE-OFFICIAL-MISSING`). A command that names a published source itself (`create pipeline --source`, `create source --from`, `show source`, `list sources`) still reads the registry. `clyote serve pipeline` sets it for its children, `clyote publish config` for its check, and `clyote mcp` when the server only reads. |
| `CLYOTE_LOG_LEVEL` | `cli/extract/src/lib.rs` (read before dispatch), `cli/extract/src/commands/serve.rs` (`run_command`, set on each `run` child of `serve`) | No. Unset means `info`. | The level of the structured events on stderr: `error`, `warn`, `info` or `debug`, in any letter case. `--log-level` on the command line wins over it. A value that is not a level, or an empty one, makes the binary exit 2 with `CLY-LOG-LEVEL-INVALID` before any other effect. The levels and the events they print are in [Log levels](run-status-and-logs.md#log-levels). |
| `CLYOTE_QUIET` | `cli/extract/src/lib.rs`, `cli/ops/src/lib.rs` (each read before dispatch) | No. Unset means the level from `--log-level` or `CLYOTE_LOG_LEVEL`. | The value `1`, and only that value, has the effect of the global `--quiet` flag: the structured events on stderr print at level `error`, so progress and information lines are dropped and errors still print. It wins over `CLYOTE_LOG_LEVEL`; `--log-level` on the command line wins over it. It does not change the exit code or what a command writes to stdout. |
| `CLYOTE_TRANSFORM_LOG_LEVEL`, `CLYOTE_ENRICH_LOG_LEVEL` | `cli/transform/src/app.rs`, `cli/enrich/src/app.rs` (each read before dispatch); `cli/extract/src/commands/serve/transform.rs` sets `CLYOTE_TRANSFORM_LOG_LEVEL` on each `clyote run pipeline` child of `serve` | No. Unset means `info`. | What `CLYOTE_LOG_LEVEL` is to `clyote`, for transform stages and for `clyote enrich`: the same levels, the same refusal of a value that is not a level. |
| `CLYOTE_TRANSFORM_QUIET`, `CLYOTE_ENRICH_QUIET` | `cli/transform/src/app.rs`, `cli/enrich/src/app.rs` (each read before dispatch) | No. | What `CLYOTE_QUIET` is to `clyote`, for transform stages and for `clyote enrich`: the value `1` has the effect of the global `--quiet` flag. |
| `CLYOTE_TRANSFORM_BIN`, `CLYOTE_ENRICH_BIN`, `CLYOTE_BIN`, `CLYOTE_OPS_BIN`, `CLYOTE_MCP_BIN` | `core/runtime/src/companion.rs`, `core/runtime/src/companion/forward.rs` | No. Unset means the running executable, or, in a build that leaves the surface out, the one beside it; `PATH` is never searched. | Absolute path of the `clyote-transform`, `clyote enrich`, `clyote`, `clyote ops` or `clyote mcp` executable used by `clyote serve pipeline`, `clyote validate` of a serve project, `clyote create stage`, `clyote help`, and by `clyote enrich`, `clyote ops` and `clyote mcp`, which replace the process with it. The executable must report the same release. |
| `CLYOTE_SERVE_FAILURE_BACKOFF_MAX_SECONDS` | `cli/extract/src/commands/serve/interval.rs` (`failure_backoff_from_env`) | No. Unset means a 300-second cap; `0` turns the backoff off. | The longest wait, in seconds from 1 to 3600, that a timer waits after a failed run, capping `interval_seconds * 2^(failure_streak - 1)` (the pipeline's cadence under `serve project`). A value that is not a whole number keeps the 300-second cap, and a larger value is capped at 3600. It applies to each timed loop of `clyote serve pipeline`: a Pipeline with `interval_seconds`, and each timer of `serve project`. |
| `CLYOTE_SERVE_AUTH_TOKEN` | `core/core/src/serve_auth.rs` | Required for non-loopback binds unless the previous token is set. | The serve token of `clyote serve pipeline`, with and without `--rules`, at least 32 bytes (`CLY-SERVE-AUTH-TOKEN-TOO-SHORT` otherwise, exit code 2). It is required on `/run`, `/status`, `/pubsub`, the hosted routes and, with `--rules`, on every route of the listener, as `X-Clyote-Token: <token>` or `Authorization: Bearer <token>`. `/healthz` and `/readyz` stay unauthenticated for probes. A document cannot read it through `env:` (`CLY-SECRET-ENV-RESERVED`). |
| `CLYOTE_SERVE_AUTH_PREVIOUS_TOKEN` | `core/core/src/serve_auth.rs` | No. | A second token accepted during rotation, with the same length rule. Remove it after callers switch to the primary token. Either token enables authentication. |
| `CLYOTE_SERVE_AUTH_TOKEN_SHA256` | `core/core/src/serve_auth.rs` | No. | The SHA-256 digest of the serve token, `sha256:` and 64 lowercase hex digits, from `clyote serve token-digest`, in place of `CLYOTE_SERVE_AUTH_TOKEN`. The process holds no plaintext token: it hashes the presented token and compares digests in constant time. Setting both is refused (`CLY-SERVE-AUTH-TOKEN-AND-DIGEST`), and a malformed digest is refused (`CLY-SERVE-AUTH-DIGEST-MALFORMED`), both with exit code 2. It satisfies the token requirement of a non-loopback bind. A document cannot read it through `env:`. |
| `CLYOTE_SERVE_AUTH_PREVIOUS_TOKEN_SHA256` | `core/core/src/serve_auth.rs` | No. | The digest of the previous token, accepted during rotation, in place of `CLYOTE_SERVE_AUTH_PREVIOUS_TOKEN`; the same rules. |
| `CLYOTE_SERVE_AUTH_HEADER` | `core/core/src/serve_auth.rs` | No. Default `X-Clyote-Token`. | The header that carries the raw token. `Authorization` is refused as a name. |
| `CLYOTE_DOTENV` | `core/core/src/secrets/dotenv.rs` | No. | `off` (also `0`, `false`, `no` or `never`, in any letter case) keeps a process from reading the `.env` of a project, and so does a word it does not know, with a warning; `always` is accepted and changes nothing, as the file is read without it. `serve` never reads it and gives its children `off`. Leave it unset in a deployment: a deployed run takes its secrets from the environment or a secret store. See [secrets from `.env`](../reference/cli.md#secrets-from-env). |
| `CLYOTE_DOTENV_NAMES` | `core/core/src/secrets/dotenv.rs` | No. | The only names a process may take from a `.env`, separated by commas; set and empty, none. `clyote mcp` sets it for the commands it starts, from its `--secret-env`. Do not set it yourself. |
| `CLYOTE_SECRET_REFS` | `core/runtime/src/composition.rs` | No. | The only secrets of a store a document may name (Secret Manager, `awssm:`, the local secrets file), one reference a line; unset, any that is named. The password of a token ledger or a `postgres://` config location that the environment or the command line names is read beside them. `clyote mcp` sets it for the commands it starts, from its `--secret-ref`. Do not set it yourself. |
| `CLYOTE_IDENTITY_HOSTS` | `core/core/src/destinations/service_root.rs` (`check_identity_host`, `check_identity_server`) | For a gateway, proxy or private name of your own in front of a Google or Azure service, with no token in the document, and for every PostgreSQL server with `auth: gcp_iam` that is not this machine. | The hosts, besides the provider's own and this machine, that may get the Google or Azure login of this machine, over TLS: `host` or `host:port`, separated by commas. A `host` alone means port 443, and port 5432 for PostgreSQL. Set it where `clyote` runs; a `.env` and `settings.yaml` cannot. `clyote mcp` hands it to the commands it starts only with `--pass-env CLYOTE_IDENTITY_HOSTS`. A BigQuery source and a Sheets or Pub/Sub destination also reach such a host, and this machine, at a private address. |
| `CLYOTE_CONFIG_LOCATION` | `core/runtime/src/config_location.rs` | No. Unset means the project folder, then `CLYOTE_CONFIG_DIR`. | Where names of pipelines and manifests are read from: a folder, or the `gs://`, `s3://`, `az://` or `postgres://` address a project was [published](clyote-config-outside-image.md#publish-a-version) to. `--config-location` wins over it. It holds no password: a `postgres://` address names its secret in `password_secret`. |
| `CLYOTE_NO_UPDATE_CHECK` | `cli/extract/src/commands/update/notice.rs` (`allowed`) | No. Unset means a person at a terminal may be told once a day. | Any value but `0` turns off the [daily line](upgrading.md#the-daily-line) that says something newer exists, and its two requests. A scheduled run or a service needs none: without a terminal there is no line. |
| `CLYOTE_CONFIG_SNAPSHOT` | `core/runtime/src/config_location.rs` | No. | Set by a command for the commands it starts: the folder that holds the version it read, so that all of them read the same one. Do not set it yourself. |
| `CLYOTE_CONFIG_LOCATION_OPTION` | `core/runtime/src/config_location.rs` | No. | Set by a command given `--config-location`, for the commands it starts: that address, so that a command they suggest repeats the option. Do not set it yourself. |
| `CLYOTE_OWN_FOLDER` | `core/core/src/home.rs` | No. | The folder of samples and of the sources of no project, instead of `~/.clyote`. `clyote mcp` sets it for the commands it starts, which get no `HOME`. Do not set it yourself. |
| `CLYOTE_PIPELINE_FILE` | `core/runtime/src/pipeline_arg/selector.rs` | No. | Set by `clyote mcp` for the commands it starts: the file of the pipeline it checked, so that a part after it (`FILE.PART`) is never read as another file. Do not set it yourself. |
| `CLYOTE_CONFIG_DIR` | `cli/extract/src/commands/config_dir.rs` (`root`) | No. Unset means `~/.clyote`. | The local root, the analog of `_clyote/`: `config/` holds `pipelines/`, `manifests/` and `settings.yaml`; the store of each `local` destination without a `path` is `_clyote/control/<pipeline id>/` (`control/<pipeline id>/` where an earlier release made it); `data/` holds the tables of those destinations as files. To back up what they committed, copy `control/` and `_clyote/`. A bare pipeline name resolves in `<root>/config/pipelines/` in the layout `clyote create pipeline` writes (`<id>/pipeline.yaml`). A selector with a path or a bucket address is used as written. See [External configuration](clyote-config-outside-image.md). |
| `OTEL_SDK_DISABLED` | `cli/extract/src/commands/telemetry.rs` (`from_environment`) | No. Unset means not disabled. | The standard OpenTelemetry switch: `true`, in any letter case, keeps telemetry off. Read only by a build with `--features otel`; see [observability](observability.md). |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `cli/extract/src/commands/telemetry.rs` (`from_environment`) | No. | The standard OpenTelemetry collector base URL (a sidecar, usually `http://localhost:4318`). A build with `--features otel-otlp` and the SDK not disabled exports spans and metrics to it; unset or blank keeps telemetry off. A build with `--features otel` only prints one `clyote_telemetry_unavailable` warning and exports nothing. A build without either feature ignores it. See [observability](observability.md). |
| `CLYOTE_LOCAL_SECRETS_FILE` | `cli/extract/src/commands/composition.rs:185` | No | A local JSON file of secret entries, at most 1 MiB (`cli/extract/src/commands/composition.rs:231-245`), read in place of Secret Manager. Never set it in a cloud deployment. |
| `CLYOTE_DATABRICKS_QUIESCENT_OPERATION` | `adapters/databricks/src/publication.rs` | No | Only for a Databricks destination whose recovery cannot find a lost statement id in `system.query.history`. An operator sets it to the one operation tag of the interrupted publication to confirm that no statement with that tag is running. Without it, the recovery waits. See [the Databricks destination](../reference/destinations/databricks.md). |
| `CLYOTE_TEST_MYSQL_DISPOSABLE` | `adapters/mysql/src/cdc.rs`, `adapters/mysql/src/source.rs` (ignored live tests only) | No. Read only by the ignored live tests. | Must be `1` before the ignored live MySQL tests connect to a disposable MySQL 8.4 server. |
| `CLYOTE_TEST_MYSQL_PORT` | `adapters/mysql/src/cdc.rs`, `adapters/mysql/src/source.rs` (ignored live tests only) | No. Read only by the ignored live tests. | The decimal port of the disposable MySQL server that the ignored live MySQL tests use. |
| `CLYOTE_TEST_MYSQL_PASSWORD` | `adapters/mysql/src/cdc.rs`, `adapters/mysql/src/source.rs` (ignored live tests only) | No. Read only by the ignored live tests. | The password the ignored live MySQL tests log in with. |
| `CLYOTE_TEST_PG_CDC_PORT` | `adapters/postgres/src/cdc.rs` (ignored live test only) | No. Read only by the ignored live test. | The decimal port of a disposable PostgreSQL 17 server started with `wal_level=logical`, used by the ignored live CDC test. |
| `CLYOTE_TEST_PG_CDC_PASSWORD` | `adapters/postgres/src/cdc.rs` (ignored live test only) | No. Read only by the ignored live test. | The password for that disposable PostgreSQL server. |
| `CLOUD_RUN_JOB` | `core/runtime/src/cloud_execution.rs:4` | No. Cloud Run sets it for a Job. | Read only; do not set. The run records it in its execution reference, `job:<job>/execution:<execution>` (`core/runtime/src/cloud_execution.rs:18-30`, `cli/extract/src/commands/run.rs:405-406`). |
| `CLOUD_RUN_EXECUTION` | `core/runtime/src/cloud_execution.rs:5` | No. Cloud Run sets it for a Job. | Read only; do not set. Second half of the Job execution reference (see `CLOUD_RUN_JOB`). |
| `K_SERVICE` | `core/runtime/src/cloud_execution.rs:6` | No. Cloud Run sets it for a Service. | Read only; do not set. The run records it in its execution reference, `service:<service>/revision:<revision>` (`core/runtime/src/cloud_execution.rs:26-27`). |
| `K_REVISION` | `core/runtime/src/cloud_execution.rs:7` | No. Cloud Run sets it for a Service. | Read only; do not set. Second half of the Service execution reference (see `K_SERVICE`). |

Example `env` block for a Job, as the reference module sets it (`gcp/variables.tf:336-347`), with placeholder values:

```yaml
env:
  - name: CLYOTE_CONTROL_BUCKET
    value: <destination-bucket-name>
  - name: CLYOTE_OAUTH_COORDINATION_BUCKET
    value: <coordination-bucket-name>
  - name: CLYOTE_PIPELINE_CONFIG_SHA256
    value: <sha256-of-pipeline-document-64-hex-digits>
```

### Hooks for tests and image builds

Do not set these in a production deployment.

| Variable | Read at | Required | Meaning |
| --- | --- | --- | --- |
| `CLYOTE_TEST_CA_CERT` | `cli/extract/src/commands/mod.rs:239` | No | Test only. A PEM root certificate added to the HTTPS client. Honored in debug builds only; a release build refuses the HTTP run (`cli/extract/src/commands/mod.rs:240-255`). For a private certificate authority in a release build, use the Source field `network.extra_ca_file`, which needs no variable (see [egress](egress.md#a-private-certificate-authority)). |
| `CLYOTE_TEST_EGRESS_STRICT` | `cli/extract/src/commands/mod.rs:193` | No | Test only. Makes a debug build's source client refuse private, loopback and metadata destinations as a release build does (`egress_policy`, `cli/extract/src/commands/mod.rs:203`). A release build is strict without it, so it has no effect there. See `docs/operations/egress.md`. |
| `CLYOTE_TEST_TODAY` | `core/core/src/secrets/expiry.rs:72` | No | Test only. The day, as `YYYY-MM-DD`, a debug build counts the expiry of a secret from, in place of today in UTC. A release build ignores it. |
| `CLYOTE_TEST_RELEASE_URL` | `cli/extract/src/commands/update/look.rs` (`test_release_url`) | No | Test only. The address a debug build asks for the newest release, such as a server of this machine. A release build ignores it. |
| `CLYOTE_TEST_STDERR_TERMINAL` | `cli/extract/src/commands/update/notice.rs` (`test_terminal`) | No | Test only. `1` makes a debug build take standard error for a terminal, for the daily line. A release build ignores it. |
| `CLYOTE_TEST_ABORT_AT` | `core/runtime/src/flat_parts.rs` (`abort_at`) | No | Test only. Names a point (`after_upload`, `before_flat_parts`) at which the run stops dead, as a killed instance does, so a test can inspect what it left behind. |
| `CLYOTE_TEST_HOLD_AT` | `core/runtime/src/flat_parts.rs` (`hold_at`) | No | Test only. `after_upload:N` makes the run wait for good, after one `clyote_test_hold` WARNING line on stderr, once the Nth part of the process is staged and before its commit, so a test can kill it there with a signal. |
| `CLYOTE_GCS_LOOPBACK_ENDPOINT` | `core/runtime/src/composition.rs` (`gcs_client`) | No | Test only. Points the GCS data client and the control client of a `clyote run pipeline`, and the client of `clyote check pipeline` for a `gcs` destination, at an `http://` loopback endpoint (`127.0.0.0/8`, `[::1]` or `localhost`, with an explicit port) with anonymous credentials (`providers/gcp/gcs-client/src/loopback.rs`). A value that is not such an endpoint fails the run; the real endpoint is never a fallback. A set variable prints one `clyote_gcs_loopback_endpoint_active` WARNING line on stderr for each client it builds. |

## Shared settings: `settings.yaml`

A project may hold one `settings.yaml`, beside `pipelines/` and `manifests/`, with the defaults its Pipelines share. It is optional: no command creates it or asks for it.

```yaml
api_version: clyote/v1
kind: settings
control:
  type: gcs
  bucket: acme-control
telemetry:
  endpoint: https://otel.example.com:4318
  headers_secret: env:OTEL_HEADERS
notify:
  - url: env:ALERT_WEBHOOK_URL
    on:
      - failure
      - recovery
enrich:
  token_limit: 1000000
  token_limit_period: month
  token_ledger: gs://acme-control/tokens
log:
  level: warn
  format: json
secrets:
  expiry_notice_days: 30
resources:
  instance_memory_bytes: 2147483648
  dedup_spill_dir: /mnt/spill
sample:
  path: .clyote/samples
  keep_days: 7
update_check: false
serve:
  bind: 0.0.0.0
  port: 8080
  max_active_runs: 2
```

A value is taken from the first of these that gives it: a flag, the environment, the Pipeline, `settings.yaml`, the built-in default. The file holds references to secrets, never a value, and a key it does not know is refused. A file that is wrong stops every Pipeline of the folder; `validate` refuses its manifests with it, and `publish config` publishes nothing. `clyote validate pipeline <name>` prints the file and says which file gave each value that is not a default; `--json` has the same under `settings`. The shape is [`clyote-settings.schema.json`](../../schemas/clyote-settings.schema.json).

| Key | What it is the default of |
| --- | --- |
| `control`, `control_secret` | The [control location](../reference/destinations/README.md#control-records-in-another-place) of every `gcs`, `s3` and `azure_blob` destination that names neither. |
| `telemetry.endpoint`, `telemetry.headers_secret` | Where `clyote run pipeline`, with its transform and enrich stages, and `clyote serve pipeline` send [telemetry](observability.md) when no `OTEL_EXPORTER_OTLP_*ENDPOINT` variable is set. `headers_secret` is read from the environment or a secret manager, not from `.env`. A command that the MCP server starts does not take telemetry from this file. When `headers_secret` cannot be read, the command goes on without it and writes the warning `clyote_telemetry_settings_secret_unavailable`. |
| `notify` | The [targets](notify.md) of a Pipeline that has no `notify` key. |
| `enrich.token_limit`, `token_limit_period`, `token_ledger` | `CLYOTE_TOKEN_LIMIT`, `CLYOTE_TOKEN_LIMIT_PERIOD` and `CLYOTE_TOKEN_LEDGER`, when the variable is not set. `token_ledger` takes every address the variable takes; the user, password, schema and TLS mode of a `postgres://` ledger stay in [their variables](enrich.md#where-the-ledger-lives). |
| `log.level` | `CLYOTE_LOG_LEVEL`: `error`, `warn`, `info` or `debug`, for `clyote run pipeline` with its stages and `clyote serve pipeline`. `--log-level`, `--quiet` and the level and quiet variables win over it (also `CLYOTE_TRANSFORM_*` and `CLYOTE_ENRICH_*`). At a terminal it does not turn the steps into log lines. |
| `log.format` | `--log-format`, for the same commands: `auto`, `human` or `json`. The flag wins over it, and with `--json` it is not read. `serve pipeline NAME --rules FILE` takes the level and not the format. |
| `secrets.expiry_notice_days` | The 14 days before the `expires_on` of a secret from which commands [warn](pipeline-keys.md#when-a-key-expires): a whole number from 0 to 365. A command that the MCP server starts takes it too. |
| `resources.instance_memory_bytes` | `CLYOTE_INSTANCE_MEMORY_BYTES`, from 64 MiB to 1 TiB, in bytes. It is the most the process may use: with a smaller limit of the container, that one counts. The variable wins over both. A command that the MCP server starts takes it only when it is smaller than the container's limit or, with none, than the machine's memory (read on Linux); with no container limit it then counts as 4 GiB at most. |
| `sample.path` | The folder of the [samples](../reference/cli.md#samples) of the Pipelines of this folder. Relative to this file without `..`, or absolute, such as another disk; never a web or bucket address. A new or empty folder, or one that holds samples already: a folder with other files in it is refused. No folder of the way from the file's folder down to it may be a link, nor `.clyote` or `samples` when it is left out, and a sample whose rows hold a link is not read. A command that the MCP server starts takes a relative one only. Left out, `.clyote/samples` of the project. A config read from a bucket or PostgreSQL, and `--source`, keep samples in your own folder. |
| `sample.keep_days` | The days a sample is read, from 1 to 90; 7 when left out. After them a later `run` deletes it ([where a sample is kept](../reference/cli.md#where-a-sample-is-kept)). For `--source`, from `config/settings.yaml` of your own folder (`~/.clyote`, or `CLYOTE_CONFIG_DIR`). An older Clyote refuses a file with a `sample` block. |
| `update_check` | `false` turns off the [daily line](upgrading.md#the-daily-line) that says something newer exists, and its requests, for the commands run on this folder; `CLYOTE_NO_UPDATE_CHECK=1` turns it off everywhere. |
| `resources.dedup_spill_dir` | `CLYOTE_DEDUP_SPILL_DIR`: the absolute path of a folder of this machine. A relative path is refused when the file is read; a folder that is not there fails as the variable does, and the message names `settings.yaml`. A command that the MCP server starts does not take it. |
| `serve.bind`, `serve.port` | `--bind` and `--port` of `clyote serve pipeline`, `serve pipeline NAME --rules FILE` included. The flags win. `bind` wins over the `0.0.0.0` of a container platform, and an address other than loopback still needs a serve token. |
| `serve.max_active_runs` | `--max-active-runs`, at least 1. The flag wins. A serve project has its own `limits`. A Pipeline with a webhook stream needs 1. |

`resources` is read by the commands that load a Pipeline of the folder; `limits.memory_bytes` of a serve project and `--memory-limit-bytes` win as they do over the variables.

`log` is taken once the command knows its Pipeline: what it says before that follows the flags and the variables. A command that the MCP server starts takes neither key. `serve project FILE` takes `log`, `resources`, `serve.bind` and `serve.port` from the `settings.yaml` beside `FILE`, when there is one, not from those of its Pipelines.

**`control` and other destination types.** `bigquery`, `databricks`, `pubsub`, `sheets`, `kafka` and the database types do not take `control` from this file, and that is no error: `validate` says so once, with the reason. A directory of a machine (`type: local`) is refused here.

**One folder, one place.** Two copies of this folder, such as dev and prod, must not share a `control` place with the same pipeline ids: give each its own `prefix` in the block.

**A Pipeline that has run.** Adding, changing or removing `control` here moves the control records of every Pipeline that takes it, as the same change in the Pipeline would. A Pipeline that has records in the former place is refused (`CLY-CONTROL-MOVED`) before the source is read, and nothing starts from zero (`bigquery` and `databricks` do not take the block from this file): see [do not move the records of a Pipeline that has run](../reference/destinations/README.md#do-not-move-the-records-of-a-pipeline-that-has-run). Before you add the block to a folder whose Pipelines have run, give each of those Pipelines its own `control` block that names where its records are, or leave the block out.

**Where the file travels.** It goes with the folder: to git, into the image, or under `_clyote/config/settings.yaml` of a `gs://`, `s3://` or `az://` bundle ([external configuration](clyote-config-outside-image.md)), where whoever can write the object decides where the records of every Pipeline go. A run of an `s3://` bundle that is denied access to the object goes on without it and warns, because Amazon S3 answers a missing object and a refused one alike to a role without `s3:ListBucket`. It stops instead when the Pipeline has an `enrich` stage and `CLYOTE_TOKEN_LIMIT` is not set, so that no token limit is lost. Every other failure to read the file stops the run. `CLYOTE_PIPELINE_CONFIG_SHA256` pins the Pipeline document only, not this file.

## Configuration pin

`CLYOTE_PIPELINE_CONFIG_SHA256` pins the SHA-256 of the exact bytes of the pipeline document. The product computes `report.pipeline_sha256` as the hash of the bytes it read from that file (`core/core/src/load.rs:421`, `core/core/src/load.rs:1122`, `core/core/src/document.rs:111-113`, `core/core/src/document.rs:127-150`). `clyote validate --json` prints it in the report, and `clyote validate` prints it, through a pipe or with `--verbose`, as `Pipeline SHA-256:` (`cli/extract/src/commands/validate.rs:14-18`, `cli/extract/src/commands/validate.rs:37`).

The pin exists because the deployment reads the schedule and the `pipeline_id` from the same file (`gcp/variables.tf:229-231`, `gcp/variables.tf:499-503`). Terraform takes the hash of the local file named by `pipeline_config_file` (`gcp/variables.tf:74-77`, `gcp/variables.tf:231`) and passes it to the runtime. The runtime then checks the bytes it read against that value (`cli/extract/src/commands/run.rs:364-370`). So a pin that does not match the pipeline document stops the run with exit 2.

Procedure:

1. Edit the pipeline document. Keep the file Terraform reads as `pipeline_config_file` byte-identical to the object the runtime reads.
2. Publish the bundle under `_clyote/config/`, or mount it in the configuration directory.
3. Run `clyote validate pipeline <selector>` and take the `Pipeline SHA-256:` line. Or run `sha256sum <pipeline file>`. Both give the same value.
4. Set `CLYOTE_PIPELINE_CONFIG_SHA256` to that value and deploy the revision. Plan and apply.

## Secret references

A Secret Manager reference is `projects/<project>/secrets/<secret>/versions/<version>`. `<project>` is the
project ID (`example-project`) or the project number; both work. `<version>` is a number or `latest`.

Secret Manager answers a read with the resource name in the project number form, whatever the
reference names. A run compares that answer with the reference and refuses the run
(`ExecutionError::Secret`) unless:

- the secret name is the same;
- the version is the same when the reference names a number (a `latest` reference accepts the
  number the service resolved it to);
- the project segment is the same, or the reference names the project by ID and the answer names it by
  number. A reference by number never accepts a different number, and an ID never stands for a number the
  reference did not name.

The request itself names the project, so the service answers from that project only. The answer is
the project number of the project in the request, and the check never widens what the request reads.
A version pin recorded for a run (an explicit `.../versions/<n>`, always in the answer's form) must name a number
version of the same secret: `latest` is never accepted as a pin. A reference by ID and the same
reference by number resolve to the same secret and run the same way.

### AWS Secrets Manager references

A build with the `aws-secrets` feature reads AWS Secrets Manager. A reference is
`awssm:<region>/<secret>` for the current version of a secret, or `awssm:<region>/<secret>#<version>`
for one version. `<region>` is an AWS region code such as `eu-west-1`, `<secret>` is the name of the
secret (letters, digits and `/_+=.@-`; an ARN is not a reference), and `<version>` is the `VersionId`
the service assigned: 32 to 64 hexadecimal digits and hyphens. A reference without a version reads
`AWSCURRENT`.

The run reads the secret with one signed `GetSecretValue` call to
`https://secretsmanager.<region>.amazonaws.com/`, never retried, with the standard AWS credential chain
(environment, shared config, web identity, then the instance metadata service). The identity needs
`secretsmanager:GetSecretValue` on the secret, and `kms:Decrypt` on its key when the secret uses a
customer managed key. Only a text secret (`SecretString`) of 1 to 65,536 bytes is accepted. A read
reports the version it got as `awssm:<region>/<secret>#<VersionId>`, and a pinned reference is refused
unless the service answers that same version. A failure is told by a closed class (`denied`, `not_found`,
`deadline`, `unavailable`, `invalid`); the text of the service's answer is never kept, and a secret
value is never printed.

This backend only reads. Rotation of a refresh token needs `secrets` (Secret Manager and a Cloud Storage
claim bucket): an `awssm:` reference is read, never written. A build without `aws-secrets` refuses the
reference.

## Runtime identities and permissions

The reference module takes five identities as inputs and grants each one only what is listed below. Grants are as the GCP reference module gives them.

| Identity | Purpose | Grants (as the GCP reference module gives them) | Must not have |
| --- | --- | --- | --- |
| Runtime (`gcp/variables.tf:120`) | Runs the Job or the Service and reads and writes the run's scoped data. | `roles/storage.objectAdmin` on the managed folders `pipelines/<id>/`, `commits/<id>/`, `outcomes/<id>/`, `runs/<id>/`, `staging/<id>/`, `data/raw/<source>/`, `owners/data/raw/<source>/`, `control/owners/raw/<source>/` (read), the same three with `transformed` or `enriched` for its stages, and, for tables published before 0.1.4, `data/<id>/` of the destination bucket (Clyote names these objects `_clyote/control/pipelines/<id>/`, `_clyote/control/commits/<id>/`, `_clyote/control/outcomes/<id>/`, `_clyote/control/runs/<id>/`, `<prefix>/_clyote/staging/<id>/`, `<prefix>/data/raw/<source>/`, `<prefix>/_clyote/owners/data/raw/<source>/` and `_clyote/control/owners/raw/<source>/`; the reference module must grant those folders) (`gcp/variables.tf:243`, `:251-263`); the bucket must use uniform bucket-level access (`gcp/variables.tf:365-367`). The same role on the folder `<prefix>/_clyote/location/<id>/`: every run of a `gcs`, `s3` or `azure_blob` destination reads `place.json` there, writes it when a `control` block is used, and is refused when it cannot read it. Add it for the Pipeline, each stage and each stage output; the module's cited lines do not grant it. `roles/secretmanager.secretAccessor` on each exact secret in `secret_ids` (`gcp/variables.tf:265-271`). `roles/secretmanager.secretVersionAdder` only on `rotating_secret_ids` (`gcp/variables.tf:275-289`). One conditioned `roles/storage.objectAdmin` per rotating secret, limited to the guard object `oauth-rotations/<sha256("projects/<project>/secrets/<id>")>/guard.json` in the coordination bucket (`gcp/variables.tf:294-304`). For BigQuery destinations only: `roles/bigquery.jobUser` on the project (`gcp/variables.tf:308-313`) and `roles/bigquery.metadataViewer` on the dataset (`gcp/variables.tf:315-321`). | Object access on the whole destination bucket or the whole coordination bucket. `secretVersionAdder` on a secret that is not rotating. A default Google-managed service account (`gcp/variables.tf:124-128`). |
| Scheduler (`gcp/variables.tf:84`) | Must post to `POST /run` on the Service with the header `X-Clyote-Token`, on the schedule in the pipeline document (default `*/15 * * * *`, `gcp/variables.tf:230`). | `roles/run.invoker` on the Service only (`gcp/variables.tf:462-468`). An OIDC token whose audience is the Service URI (`gcp/variables.tf:485-488`). | Any data, secret or runtime-identity access. Invoker rights on the Job. |
| Benchmark (`gcp/variables.tf:95`) | Starts the benchmark Job. | `roles/run.invoker` on the Job only (`gcp/variables.tf:454-460`). | Invoker rights on the Service. Data, secret or runtime-identity access. |
| Orchestrator (optional, `gcp/variables.tf:106`) | Starts this Job with per-execution overrides and reads its executions. Null, the default, grants nothing (`gcp/variables.tf:107-109`). | A custom role with `run.jobs.run`, `run.jobs.runWithOverrides`, `run.executions.get` and `run.operations.get`, bound on the one Job (`gcp/variables.tf:431-452`). | `roles/run.developer`, which lets the holder change the Job, and `roles/run.invoker`, which lacks `run.jobs.runWithOverrides` (`gcp/variables.tf:428-430`). |
| Deployment (`gcp/variables.tf:131`) | Provisions the resources. | None in this configuration (`gcp/variables.tf:131-132`). | Runtime data access: no role on the destination or coordination bucket, the secrets or the BigQuery dataset. |

The five identities are the scheduler, benchmark, runtime, deployment and, when set, orchestrator. They must be distinct, and none may be a default Google-managed service account. The reference module checks both rules (`gcp/variables.tf:88-92`, `gcp/variables.tf:99-103`, `gcp/variables.tf:111-117`, `gcp/variables.tf:124-128`, `gcp/variables.tf:135-139`, `gcp/variables.tf:242`, `gcp/variables.tf:362-364`, `gcp/variables.tf:417-420`).

The reference module grants no BigQuery table write role. Its only BigQuery grants are `roles/bigquery.jobUser` and `roles/bigquery.metadataViewer` (`gcp/variables.tf:308-321`), so BigQuery table write access is deployment specific. An append that adds optional columns (see the BigQuery setup guide) also needs `bigquery.tables.update` on the target dataset, which a predefined role such as `roles/bigquery.dataEditor` on that dataset provides; the reference module does not grant it.

### Operational note: IAM changes take time to apply

A new `roles/run.invoker` binding on a Service did not apply at once in a trial on Cloud Run: the push subscription's first deliveries answered `403` for about 30 to 60 seconds before the first `200`. A binding removal had not taken effect after 30 seconds. Create the invoker binding some minutes before the first message, or accept the early `403` answers: Pub/Sub redelivers a non-2xx push with its retry backoff, so a message is delivered once the binding applies. Keep the dead-letter `maxDeliveryAttempts` high enough for the retries to span that time (the trial used 5 attempts, with retry delays of 10 to 60 seconds, and lost no message). Do not remove a binding to inject a failure on a short timer; its effect arrives late.

## Verifying a deployment

The product does not run these checks. Each one is an operator check that needs only `gcloud` and `docker`.

1. Operator check: the image is pinned by digest. `gcloud run jobs describe JOB --region REGION --format='value(template.template.containers[0].image)'` and `gcloud run services describe SERVICE --region REGION --format='value(template.containers[0].image)'` each end in `@sha256:` followed by 64 lowercase hex digits.
2. Operator check: the image validates its own configuration. `docker run --rm IMAGE@sha256:DIGEST validate PIPELINE_PATH` prints a first line that starts `Pipeline <id> is valid.`, and it prints the `Pipeline SHA-256:` line used in the next check.
3. Operator check: the environment block is present and the pin matches. `gcloud run jobs describe JOB --region REGION --format='yaml(template.template.containers[0].env)'` lists `CLYOTE_CONTROL_BUCKET`, `CLYOTE_OAUTH_COORDINATION_BUCKET` and `CLYOTE_PIPELINE_CONFIG_SHA256`, and the pin equals the `Pipeline SHA-256:` value from check 2. Do the same for the Service with `--format='yaml(template.containers[0].env)'`.
4. Operator check: the identities are distinct. `gcloud run jobs describe JOB --region REGION --format='value(template.template.serviceAccount)'` gives the runtime identity, and `gcloud scheduler jobs describe NAME --location REGION --format='value(httpTarget.oidcToken.serviceAccountEmail)'` gives the scheduler identity. Compare both with the benchmark, deployment and orchestrator identities. None may end in `-compute@developer.gserviceaccount.com` or `@appspot.gserviceaccount.com`.
5. Operator check: no bucket-wide grant reaches the runtime identity, except the guard object. `gcloud storage buckets get-iam-policy gs://BUCKET --format=json` for the destination bucket and for the coordination bucket shows no binding for the runtime identity, except the conditioned `oauth-rotations/` binding on the coordination bucket. For each managed folder `gs://BUCKET/NAMESPACE/PIPELINE_ID/`, `gcloud storage managed-folders get-iam-policy gs://BUCKET/NAMESPACE/PIPELINE_ID/ --format=json` lists the runtime identity only with `roles/storage.objectAdmin`.
6. Operator check: the runtime identity has no project-level role except, for BigQuery deployments, `roles/bigquery.jobUser`. `gcloud projects get-iam-policy PROJECT_ID --flatten=bindings --filter='bindings.members:serviceAccount:RUNTIME_EMAIL' --format='table(bindings.role)'` lists only those roles.
7. Operator check: the scheduler can invoke the Service and nothing else. `gcloud run services get-iam-policy SERVICE --region REGION --format=json` binds `roles/run.invoker` to the scheduler identity. `gcloud run jobs get-iam-policy JOB --region REGION --format=json` has no binding for it. `gcloud scheduler jobs describe NAME --location REGION --format='value(httpTarget.uri)'` ends in `/run` and starts with the Service URI.

## What stays in the deployment repository

- Infrastructure code for each cloud, including the GCP reference module.
- Variable values (tfvars): project, region, bucket names, pipeline ID, in-image paths and the image digest.
- Schedules and the choice of pipeline document for each deployment.
- Creation of the five identities and the grants in [Runtime identities and permissions](#runtime-identities-and-permissions).
- Image promotion: pushing the built image and recording its digest for each environment.
