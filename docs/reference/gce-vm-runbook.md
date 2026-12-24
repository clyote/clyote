# Run Clyote on a Compute Engine VM

Use a Linux VM with systemd and a Clyote release binary for its architecture.
The [service](../../deploy/systemd/clyote.service) runs one extraction with a
512 MiB memory cap. The [timer](../../deploy/systemd/clyote.timer) starts it
every 15 minutes and catches up once after downtime. A timer tick while the
service is active leaves the current run in progress.

## Attach the runtime identity

Attach a dedicated user-managed service account with the
`https://www.googleapis.com/auth/cloud-platform` OAuth scope
(`--scopes=cloud-platform` when creating the VM with gcloud). Clyote uses
Application Default Credentials from the VM metadata server.
[Compute Engine service account setup](https://docs.cloud.google.com/compute/docs/access/create-enable-service-accounts-for-instances)

Match the Cloud Run runtime's grants, scoped to the resources this pipeline uses.
Use uniform bucket-level access on the GCS bucket.

| Use | Grant |
| --- | --- |
| GCS output and control | `roles/storage.objectAdmin` on the pipeline's managed folders for data, staging, pipeline state, commits, outcomes and manifests. Use the actual bucket layout and prefix. |
| Secret Manager references | `roles/secretmanager.secretAccessor` on each referenced secret. |
| OAuth refresh-token rotation | `roles/secretmanager.secretVersionAdder` on each rotating secret and conditioned `roles/storage.objectAdmin` on its guard object in the coordination bucket. |
| BigQuery destinations | `roles/bigquery.jobUser` on the project and `roles/bigquery.metadataViewer` on the dataset, plus the dataset write permissions needed by the configured operation. Scope control-store grants to the separate control bucket. |

See the [deployment contract](../operations/deployment-contract.md#runtime-identities-and-permissions) for
the managed-folder layout, OAuth guard object path and BigQuery grants.

## Install and verify a run

Stage the release binary and the pipeline bundle in `$HOME/clyote-install`: the
source manifest at `manifests/<source id>/manifest.yaml` and the Pipeline at
`pipelines/example-pipeline/pipeline.yaml` (rename the folder and edit the
`ExecStart` of the unit if the pipeline has another id). The Pipeline names its
source manifest by id, and the bundle must hold that manifest. Copy any
referenced files under `/etc/clyote` with the same relative layout. Use
Secret Manager references for credentials and keep `clyote.env` limited to
non-secret settings. The dynamic user must be able to traverse the configuration
directory and read the pipeline bundle. Systemd reads the environment file
as root.

From the repository root on the VM, install the staged files and units:

```sh
sudo install -m 0755 "$HOME/clyote-install/clyote" /usr/local/bin/clyote
sudo install -d -m 0755 /etc/clyote
sudo cp -r "$HOME/clyote-install/manifests" "$HOME/clyote-install/pipelines" /etc/clyote/
sudo chmod -R a+rX /etc/clyote
sudoedit /etc/clyote/clyote.env
sudo chmod 0600 /etc/clyote/clyote.env
sudo install -m 0644 deploy/systemd/clyote.service deploy/systemd/clyote.timer /etc/systemd/system/
sudo systemd-analyze verify /etc/systemd/system/clyote.service /etc/systemd/system/clyote.timer
sudo systemctl daemon-reload
```

Create the environment file even if it contains only a comment. Set
`CLYOTE_CONTROL_BUCKET` for a BigQuery destination and
`CLYOTE_OAUTH_COORDINATION_BUCKET` when the pipeline uses a separate OAuth
coordination bucket.

Start one run through the service and check its journal:

```sh
sudo systemctl start clyote.service
sudo journalctl -u clyote.service -n 100 --no-pager
```

Take the run ID from the journal. For a GCS destination, confirm the stored
outcome with `clyote show run RUN_ID --pipeline PIPELINE`, which reads the bucket and
the prefix from the Pipeline. For BigQuery, the control bucket is the one named by
`CLYOTE_CONTROL_BUCKET`. The operator running this command needs read access to the
pipeline's control objects; the service account's grants do not automatically
grant access to an operator using different credentials.
[Run status and required read access](../operations/run-status-and-logs.md)

```sh
clyote show run RUN_ID --pipeline PIPELINE_FILE --json
```

Once the run succeeds, enable the timer and check the next firing:

```sh
sudo systemctl enable --now clyote.timer
systemctl list-timers clyote.timer
```

If a run fails, inspect its journal and `systemctl status clyote.service`.
Disable the timer before maintenance with
`sudo systemctl disable --now clyote.timer`. To also stop a running extraction,
use `sudo systemctl stop clyote.service` and check the terminal outcome.
