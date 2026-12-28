# Language rule and scripts run by hand

## Language rule

Verification and script safety tests are written in Rust: product logic, evidence assertions and regression tests belong in Rust, in the tests of the workspace or in [`dev/tools/clyote-ci`](../../dev/tools/clyote-ci/README.md). Shell scripts orchestrate Cargo, containers and external command line tools. Some scripts under `dev/scripts/` are Python: publishing, packaging, checks of the documentation and cloud proofs.

The gates that run in CI are listed in the [CI guide](ci-and-release-smoke.md).

## Scripts run by hand

No workflow starts these scripts: an operator runs one by hand. Those that reach a cloud need a disposable project, bucket or account, and the header of each script says how it is run.

| Script under `dev/scripts/` | What it is for |
|---|---|
| `cloud-proofs/check-collisions.sh` | Lists the data prefix before a proof run writes to it, so that no pipeline name is taken. Read only. |
| `cloud-proofs/item1-raw.sh` | A PokeAPI extract lands in Cloud Storage, and every object the commit pointer names is checked. |
| `cloud-proofs/item2-cas.sh` | Two runs of one pipeline at once: one commits and the other is refused. |
| `cloud-proofs/item3-view.sh` | A `clyote-view` pipeline reads the committed view of another one from Cloud Storage. |
| `cloud-proofs/item4-pubsub.sh` | Pub/Sub push bodies sent to a local `clyote serve pipeline`. |
| `cloud-proofs/item5-rss.sh` | Memory of a derived read over a large segmented view. |
| `cloud-proofs/selftest.sh` | Checks the proof scripts themselves, offline. |
| `cloud-proofs/cadence-client.py` | Sends `POST /run` to a deployed service at a fixed interval and records each answer. |
| `cloud-proofs/monitoring-points.py` | Prints the Cloud Monitoring points of one metric of a proof run. |
| `live-proofs/prove-aws-s3.sh` | Checks the S3 operations that Clyote relies on, in a new bucket. |
| `live-proofs/prove-azure-adls.sh` | Checks the Azure storage operations that Clyote relies on, in a new file system. |
| `live-proofs/prove-gcp-gcs-bq.sh` | A live proof of runs to Cloud Storage and to BigQuery. |
| `live-proofs/prove-cloud-run-transform-pubsub.sh` | A live proof on Cloud Run: an extract service and a transform service joined by Pub/Sub push, with runs started by Cloud Scheduler. |
| `live-proofs/prove-vm-run-mode.sh` | A live proof on a virtual machine: the systemd timer commits, and SIGTERM stops an active run. |
| `live-proofs/prove-rest-iceberg.sh` | A live proof of an Iceberg REST catalog on an S3-compatible store, read back by Trino. |
