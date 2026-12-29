# Azure Blob Storage destination

## At a glance

| Fact | azure_blob |
|---|---|
| Evidence | Emulator-tested. Never run against the Azure service. |
| Stability | Stable |
| Cargo feature | `azure` (in the `clyote` executable by default) |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. Same as `gcs`: by the primary key, in the Clyote process. |
| Formats | `avro`, `parquet`, `jsonl` |
| How a commit becomes visible | Pointer. A compare-and-set of the commit pointer sends the blob ETag in `If-Match`; a create uses `If-None-Match: *`. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `clyote repair pipeline` | Yes, through the commit pointer. `--dedup` values: `replace`, `skip_existing`, `when_changed`. Proven end to end in the `repair-emulators` job of the Gate, against the floci-az emulator; not run against Azure Blob Storage. See [repair](../repair.md#evidence-per-destination). |
| Quality-check results stored | Yes. Results are stored with the commit. |
| Operations | `status`: yes. `reset state`: yes. `ops clean`: no. `repartition` (`clyote ops repartition pipeline`): no. |
| Required settings | `container`, `format`, `account` |
| Against a live service | Tested against the floci-az emulator. Not run against Microsoft Azure. |

## Tables as plain files

After each commit the committed rows are also written to `[<prefix>/]data/raw/<source>/<table>/`, one folder per table, which any tool can read. `<source>` is the name of the source, or `source.alias`. The tables of a `transform` stage go to `data/transformed/<source>/<table>/`, of an `enrich` stage to `data/enriched/<source>/<table>/`. A file is named `<UTC start of the run>-<run id, eight characters>-<number>.<ext>`. The identity that runs the Pipeline reads what it staged and reads, writes, lists and deletes under `data/`, lists under `raw/`, and reads and creates under `_clyote/owners/`. With `auth: sas` the signature needs to read, create, write, delete and list blobs; this was not run against the service. The store keeps its own copy of the rows under `_clyote/` for now. `clyote ops publish files pipeline` does not handle this destination: a run finishes what is pending.

## Size of a deduplicated table

`limits.max_records` and `limits.max_total_bytes` bound what one run with `append_deduped` brings, not the table. A table that does not fit them together with the run's rows is merged one committed file at a time: files that hold a changed key are written again, and the others stay. Each such run reads the whole table, so its time grows with the table. A run that merges refuses such a table with `CLY-RUN-BUDGET` when it holds a key more than once, as after a load with `append`; a run between two compactions (`compact_every_runs` above 1) only adds its rows. A table with `date_partitioning` is still bound by those limits. See [Large deduplicated tables](../delivery-guarantees.md#large-deduplicated-tables).

`type: azure_blob` stages a run's objects in an Azure Blob Storage container and commits them
through the same staged protocol as the Cloud Storage destination. Its safety rests on the Blob
service's conditional writes (`If-Match`, `If-None-Match`), mapped onto the commit protocol as
described in [delivery guarantees](../delivery-guarantees.md#azure-blob-storage-destination).

**Not verified against Microsoft's service.** The client is written from the Blob service REST
API documentation and was tested only against the floci-az emulator. The emulator ignores a
condition on Put Block List, so a block upload over an existing blob is not refused there. Treat
this destination as unproven until it runs against a real storage account.

## Build

The destination is in the `azure` feature, which the `clyote` executable holds by default. A build of your
own without the defaults names it:

```sh
cargo build --locked -p clyote --no-default-features --features http,azure
```

The feature turns on `http` (the client runs on the workspace HTTP stack, with rustls) and the
object run path of the runtime. It adds no Azure SDK and no C library. In a build without the
feature, a destination of this type fails validation with `CLY-TYPE-NOT-COMPILED`.

## Document

The destination is a block of the Pipeline, under `extract` or under a stage:

```yaml
destination:
  manifest: azure_blob
  config:
    account: examplestorage
    container: clyote-data
    auth: workload_identity
    format: parquet
```

| Field | Required | Meaning |
|---|---|---|
| `account` | yes | Storage account name: 3 to 24 lowercase letters or digits. |
| `container` | yes | Container name: 3 to 63 lowercase letters, digits or hyphens, starting and ending with a letter or digit, with no double hyphen. It is the destination's namespace. |
| `auth` | no | `shared_key` (default), `sas`, `workload_identity` or `managed_identity`. |
| `secret` | for `shared_key` and `sas` | A secret reference that holds the account key (`shared_key`) or the shared access signature (`sas`). Refused for the other two kinds. |
| `client_id` | no | Client ID of a user-assigned managed identity. Accepted only with `managed_identity`. |
| `endpoint` | no | A custom endpoint origin. Without it, requests go to `https://<account>.blob.core.windows.net`. |
| `allow_insecure_loopback` | no | `false` when absent. `true` allows a plain `http` endpoint on a loopback address, for a local emulator. |

Fields that name a Cloud Storage bucket or a raw path (`bucket`, `raw_path`) are not accepted.
`table: iceberg` and the `iceberg` block are (see [Iceberg tables](#iceberg-tables)). Pipeline-level fields (`prefix`,
`write_mode`, `schema` and the others the destination schema lists) keep their usual meaning.

## Iceberg tables

Experimental. `table: iceberg` publishes an Iceberg snapshot of the committed view through a `rest` catalog after
the commit, in a build with `azure` and `iceberg-rest` (or `iceberg`). The table lives in the destination's own
container, at an `abfss://CONTAINER@ACCOUNT.dfs.core.windows.net/PATH` location that Clyote forms from `container` and
`account`; `iceberg.table_location`, when given, starts with that authority. A table in another container, account or
store is refused before the run writes a data file, and a `biglake` catalog is refused. The format is `parquet`. Delivery
stays at-least-once. No storage account and no emulator has run it. A storage account of a sovereign cloud, or a custom
`endpoint`, does not change the `abfss://` authority, which always ends in `dfs.core.windows.net`: unverified. The full
reference is the [Iceberg destination](../../compatibility/iceberg-destination.md) page.

## Authorization

- **`shared_key`**: the secret holds the account key, in base64. Each request carries a Shared Key
  signature (HMAC-SHA256 over the canonicalized headers and resource) and the `2023-11-03` service
  version.
- **`sas`**: the secret holds the shared access signature query. The signature must grant create,
  write, delete, read and list on the container, because the commit protocol uses each of them.
- **`workload_identity`**: Microsoft Entra ID through a federated token file, as the Kubernetes
  workload identity webhook provides it. The client reads `AZURE_FEDERATED_TOKEN_FILE`,
  `AZURE_CLIENT_ID` and `AZURE_TENANT_ID`, and `AZURE_AUTHORITY_HOST` when it is set. It exchanges
  the file's token for a storage token and renews it five minutes before it expires.
- **`managed_identity`**: Microsoft Entra ID through the instance metadata service at
  `169.254.169.254`, which answers over plain HTTP on a link-local address. That address is fixed in
  the client. It is the only plain-HTTP request the destination makes without `allow_insecure_loopback`.

The storage token is requested for `https://storage.azure.com/`. A run or a check resolves its
secret reference once; a missing or unreadable secret fails with the diagnostic code of the secret
resolution, as the other destinations do.

## Endpoints

- The default is `https://<account>.blob.core.windows.net`, with the account in the host name.
- A custom `endpoint` must be an `https` origin. Plain `http` is refused unless the host is a
  loopback address and `allow_insecure_loopback` is `true`.
- A custom endpoint whose host is Azure's and names the account, `<account>.` and then one of the
  four domains below or a name below it (`orders.blob.core.usgovcloudapi.net`,
  `orders.z12.blob.storage.azure.net`), is used as the default is: `<endpoint>/<container>/...`.
  Every other custom endpoint, an emulator or a gateway, is path-style:
  `<endpoint>/<account>/<container>/...`.
- Requests pass the same egress policy as the other HTTP-backed adapters.
- With `workload_identity` or `managed_identity`, the login of the machine goes to these hosts only,
  over `https` on port 443: `blob.core.windows.net`, `blob.core.usgovcloudapi.net`,
  `blob.core.chinacloudapi.cn`, `blob.storage.azure.net` and the names below them. It also goes to a
  loopback address, to the host of `AZURE_STORAGE_SERVICE_ENDPOINT`, and to a host named in
  `CLYOTE_IDENTITY_HOSTS` (`host`, or `host:port`, separated by commas), which is set where `clyote`
  runs and never by a document or a `.env`. Any other `endpoint` stops with
  `CLY-EXECUTION-IDENTITY-HOST-REFUSED` before a token is asked for.

## Objects and the run record

A store failure that names no cause can be an ETag Clyote cannot read as a generation: the service
sent none, a weak one (`W/`), or one of another form. Clyote does not guess the blob's identity, so
the run stops with a store failure. The client logs `clyote_store_etag_unreadable` at `ERROR`, with
the operation, the blob name, and the reason (`missing`, `weak`, or `unknown form`). The blob's
contents are not implicated; check the account's responses and any proxy that rewrites headers.

Objects are written under the destination's pipeline prefix. The control records of the commit
protocol lie under the prefix's hidden root, `<prefix>/_clyote/`, in the same container.

A run that succeeds prints its run record and each committed output as URIs of the form
`azure-blob://<container>/<prefix>/...`. The URI carries the container but not the account. The
URI contract of the destination passes only the container, so two destinations in different
accounts that share a container and a prefix print the same object URI. Read the account from the
`destination` block of the Pipeline, not from the URI.

A `control` block can keep the control records in another place: see [Control records in another place](README.md#control-records-in-another-place).

## Empty overwrite

`reject_empty_overwrite` is a boolean setting of the destination. The default is `true`. With the write mode `overwrite` or `overwrite_deduped`, a run in which a full-refresh stream returns no rows, and whose current view has rows, is refused: the run fails with `empty_overwrite_rejected`, nothing of it is published, and the data of the previous run stays. The append modes are unchanged. Set it to `false` for full-refresh streams that are sometimes empty, knowing that an empty stream then replaces the previous data with nothing. A stream that has no data yet is never refused.

## Schema drift

Files carry the type of the schema they were written under. The destination supports `additive: apply | refuse`, `removal: keep | refuse` and `widening: refuse | apply`. After a change the view holds files of two schemas, so a reader matches columns by name. See [Schema drift](../schema-drift.md). Tested against an emulator only.


## Not available for this destination

The Cloud Storage destination's other features do not work for `azure_blob` in this release:

- **Domain events** (`output.events`): not published. The `events` feature requires `gcs`.
- **Raw file landing** (`raw_path`): not available. The destination accepts no files. `layout`
  and `empty_part` are Cloud Storage fields and are not accepted here.
- **Collection** (`clyote ops clean pipeline`): it handles the `gcs` destination only. It does not collect
  `azure_blob` objects.
- **The destination check**: it writes one uncommitted block to a probe blob named
  `clyote-write-probe` and passes only on `201 Created`. An uncommitted block creates no blob, and
  the service discards it on its own schedule. That the probe proves write permission is not
  verified against the service.

## Leftover staged parts

A run that stops after it uploaded its parts and before the pointer names them (a killed process, a lost lease) leaves those parts under `[<prefix>/]_clyote/staging/<pipeline>/<run>/<attempt>/`. No reader sees them, because no commit references them, but they take space and nothing collects them: `clyote ops clean pipeline` does not handle `azure_blob`.

Do not put an age-based lifecycle management rule on `_clyote/staging/`. Committed views and history reference the staged blobs in place, so such a rule deletes data that is live. Blocks that were uploaded and never committed into a blob need no rule: the service discards them on its own schedule. Committed staged blobs are removed by hand: list `_clyote/staging/<pipeline>/`, keep every blob that a committed view or the history of the pipeline names, and delete the attempts that nothing names once their run is no longer active (`clyote status pipeline`). Until `ops clean` covers `azure_blob`, that is the whole of the cleanup.

## Tests

- **Unit tests** (`providers/azure/blob-client/tests/unit/`, `providers/azure/blob/tests/unit/`)
  cover Shared Key signing, the ETag-to-generation mapping, error mapping, the XML of the list and
  block-list calls, endpoints, credentials and the destination's configuration. They run with a
  scripted HTTP fake, with no network.
- **Emulator tests** (`providers/azure/blob-client/tests/emulator_blob.rs`) are `#[ignore]`d.
  They run only when the environment names an emulator:
  - `CLYOTE_TEST_FLOCI_AZ`: the emulator's base URL, for example `http://127.0.0.1:4577`.
  - `CLYOTE_TEST_FLOCI_AZ_KEY`: the account key of the emulator's `devacct` account, in base64.
  - `CLYOTE_TEST_FLOCI_AZ_CONTAINER`: an existing container, `clyote-conformance` by default.

  Run them with `cargo test -p clyote-azure-blob-client -- --ignored`. The race test starts sixteen
  conditional writers at once, in each of fifty rounds, and requires exactly one winner per round.
  The block-list condition test is marked as expected to fail on the emulator, for the reason
  above.

The unit and emulator tests were not run against Microsoft's service, and no test shows the
behavior of a real account.

## A path of your own for the tables

With `path` in the destination, the tables go to `<container>/<path>/<table>/`, exactly as written: no `data/` is added. Control records and staged objects stay where they are. `path` wins over `source.alias`, and is refused together with `prefix` or `raw_path`. A table already published keeps its folder.

The tables of the stages go to `<path>/transformed/<table>/` and `<path>/enriched/<table>/`. The identity that runs the Pipeline needs on `<path>/` the access it needs under `data/`: read, write, list and delete.

```yaml
destination:
  manifest: azure_blob
  config:
    account: examplestorage
    container: my-container
    auth: workload_identity
    path: warehouse/shop
    format: parquet
```
