# Kafka-compatible topic destination

## At a glance

| Fact | kafka |
|---|---|
| Evidence | Full refresh ran against a Redpanda broker; the rest against stand-ins. |
| Stability | Experimental |
| Cargo feature | `kafka` (in the `clyote` executable by default) |
| Full refresh write modes | `append` |
| Incremental write modes | `append` (needs a `control` location) |
| Deduplication | No. A consumer deduplicates on the key of the message plus the control columns in its value: `_clyote_raw_id` is the same for a record in every attempt of one run. |
| Formats | none |
| How a commit becomes visible | Request. The messages of a stream are sent to each partition in batches of `batch_max_records`, and batches are separate requests. Without a `control` location there is no commit pointer or cursor. |
| Schema drift | No. The destination keeps no typed columns to change. |
| `clyote repair pipeline` | No. `clyote repair pipeline` is refused with `CLY-REPAIR-DESTINATION-UNSUPPORTED`. |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status` and `reset state`: only with a `control` location. `ops clean`: no. `repartition`: no. |
| Required settings | `bootstrap_servers`, `topic` |
| Against a live service | Full refresh ran against Redpanda v24.3.7 in a container, in the [full sweep](../../operations/release-sweep.md). Incremental runs, TLS and SASL did not, and neither Apache Kafka nor a managed service was used. See [Tests](#tests). |

> [!NOTE]
> **Experimental.** The Kafka-compatible destination is experimental: its full refresh is proven against one broker, and the rest against stand-ins only; behaviour and settings may change in a later release.
>
> This destination was written against the published Kafka protocol as the `rskafka` client speaks it. Most of its run tests use a recording stand-in for the brokers. Five tests use a disposable Redpanda broker; they run in the full sweep before a release, not on every pull request. It has not been run against Apache Kafka.

The `kafka` destination (`clyote-kafka`, Cargo feature `kafka`) sends each extracted record as one message to one topic of an Apache Kafka cluster or of a broker that speaks the Kafka protocol (Redpanda and similar). It takes the shape of the [Pub/Sub destination](pubsub.md): one message for each record, the full [output contract](../output-contract.md) row as the value, and a cursor kept in a `control` location because a topic cannot hold one.

## The message

| Part | Content |
| --- | --- |
| Key | The primary key of the stream, when the stream declares one and `message_key` is `primary_key`. One field is the key as it is (a string as its text, another value as its JSON text). Several fields are the JSON array text of their values. A record with a missing or null part of the key, or a stream with no primary key, sends no key. |
| Value | One JSON object: each control column of the output contract under its own name (`_clyote_raw_id`, `_clyote_extracted_at`, `_clyote_loaded_at`, `_clyote_generation_id`, `_clyote_metadata_json`), and `_clyote_record_json` holding the record. The record and the metadata are JSON values in the object, not JSON text inside a string, and a number keeps the token the source sent. Instants are RFC 3339 with milliseconds and a `Z` suffix. The generation is a JSON integer, and a row without one is refused. |
| Headers | `_clyote_stream` (the stream name, or `namespace/name`) and `_clyote_run_id` (the run identifier). |
| Timestamp | The instant the run extracted the record (`_clyote_extracted_at`), so a retry of a run stamps the same time. |

No column is added to the contract. A value larger than `max_message_bytes` (key, value and headers together) ends the run as a sink failure before anything is sent.

### Partitions

The client sends to a partition it names, so the destination chooses the partition. It asks the cluster for the partitions of the topic when the run begins. A keyed message goes to the partition `murmur2(key) mod partition count`, the function the Java producer's default partitioner uses, so the records of one key stay in order inside one partition and a Java consumer group sees them where a Java producer would have put them. A message with no key goes to the partitions in turn. Adding partitions to a topic changes where a key goes, as it does for any Kafka producer. The topic must exist: the destination never creates one.

## Configuration

| Field | Required | Description |
| --- | --- | --- |
| `bootstrap_servers` | Yes | The brokers to ask first, each as `host:port` (a bracketed host for an IPv6 address). At most 16, none twice. The client learns the rest of the cluster from them. |
| `topic` | Yes | The topic. Letters, digits, `.`, `_` and `-`, at most 249 bytes. |
| `tls` | No | Whether the connection uses TLS (default `true`). The broker's certificate is checked against the platform trust store. A private certificate authority has to be in that store; the destination has no setting for one (see [a private certificate authority](../../operations/egress.md#for-every-connection-of-the-process)). |
| `sasl_mechanism` | No | `plain`, `scram-sha-256` or `scram-sha-512`. Set it with `sasl_username` and `sasl_password_secret`, or set none of the three. |
| `sasl_username` | With `sasl_mechanism` | The user name of the login. |
| `sasl_password_secret` | With `sasl_mechanism` | A secret reference to the password. The password is never a field of a document, a log line or a diagnostic. The resolved version is recorded with the run. |
| `message_key` | No | `primary_key` (default) or `none`. With `none` no message has a key and the messages spread over the partitions in turn. |
| `compression` | No | `none` (default), `gzip` or `snappy`. Each batch sent to a partition is compressed as a whole. |
| `max_message_bytes` | No | The largest message (default 1000000, from 1024 to 16777216). Keep it under the `message.max.bytes` of the broker, or of the topic when the topic sets its own limit. |
| `batch_max_records` | No | The most messages in one request to a partition (default 500, at most 10000). |
| `batch_max_bytes` | No | The most bytes in one request to a partition (at most 67108864). It is never less than `max_message_bytes`, and defaults to `max_message_bytes` or 1000000, whichever is larger. |
| `request_timeout_seconds` | No | How long one call to the brokers may take before the batch counts as not acknowledged (default 30, at most 300). |
| `control` | For an incremental stream and an [asynchronous job](#sync-modes) | The [control location](#incremental-streams-and-the-control-location): the store that keeps the commit pointer, the cursor and the receipts. A block with `type` (`gcs`, `s3`, `azure_blob`, `local` or `postgres`), the namespace of that type (`bucket`, `container`, `path` or `database`), an optional `prefix`, and the settings that type needs to open its store (`region`, `endpoint`, `account`, `auth`, `client_id`, `allow_insecure_loopback`; for `postgres` see [the server settings](pubsub.md#a-control-location-in-postgresql)). |
| `control_secret` | No | A secret reference for the control location, for a type whose store needs a credential. |
| `write_mode` | No | Only `append`. |

A login in clear text is accepted only when every broker is on this machine: `clyote validate` refuses `tls: false` with a login for any other broker, with `CLY-KAFKA-DESTINATION-INVALID` at `/tls`. Every refusal of this destination carries that code and the path of the value that cannot be used.

Settings the destination does not offer, and why:

- **Acknowledgement level.** It is fixed: a batch is sent with `acks=all`, and the destination counts it as sent only when the brokers acknowledged every message of it.
- **Idempotent producer and transactions.** The client does not implement them. A broker therefore cannot drop a batch that the client sent twice; see [Delivery is at-least-once](#delivery-is-at-least-once).
- **`lz4` and `zstd`.** Their codecs of the client wrap C libraries, which this build does not link.
- **Linger.** The run already holds every message until the source has ended, then sends them, so a wait to fill a batch has nothing to add. `batch_max_records` and `batch_max_bytes` bound a request.
- **Other logins and transports.** Kerberos and OAuth bearer logins, a custom certificate authority, a client certificate and a schema registry are not supported.

```yaml
api_version: clyote/v1
kind: pipeline
id: orders-events

extract:
  source:
    manifest: orders-api
  destination:
    manifest: kafka
    config:
      bootstrap_servers:
        - "broker-1.example:9093"
        - "broker-2.example:9093"
      topic: raw-events
      sasl_mechanism: scram-sha-512
      sasl_username: clyote
      compression: gzip
      control:
        type: gcs
        bucket: acme-clyote-control
        prefix: kafka/raw-events
    secrets:
      sasl_password_secret: env:KAFKA_PASSWORD
  streams:
    - name: orders
      sync_mode: incremental
  output:
    write_mode: append
```

## The client

The destination uses the `rskafka` crate, version 0.6.0 (licence `MIT OR Apache-2.0`, written in Rust, on `tokio`), with its TLS and its gzip and snappy codecs, and not its `lz4` and `zstd` codecs. It speaks the protocol in Rust, with TLS from `rustls`, so no client built on `librdkafka` is linked and the build needs no C compiler for it. Writing the protocol by hand (versions of the metadata, produce and SASL requests, the record batch format and its checksum, and the compression framing) would be some two thousand lines of binary encoding that no broker has checked, and a wrong byte in it is a rejected or a doubled message.

What `rskafka` does not do bounds what this destination can promise: it has no idempotent producer and no transactions, it sends one request to one partition for each call, and it retries a connection error by itself, so a request can reach a broker twice. Its last release is from March 2025.

## Sync modes

`full_refresh` runs as it always did: with no `control` setting, every successful run sends every record the source returned and keeps nothing else.

`incremental` is accepted when the document declares a `control` location. A topic cannot hold a committed cursor and offers no conditional write that could fence one, so the cursor is kept elsewhere (the next section). Without `control`, `clyote validate` refuses an `incremental` selection with `CLY-SYNC-DESTINATION-INCOMPATIBLE`, and the message names the `/control` setting that is missing. The write mode of an incremental selection is `append`.

A stream of an API that starts an [asynchronous job](../clyote-manifest.md#4-asynchronous-jobs), or that reads such a stream as its parent, needs a `control` location in `full_refresh` too: the record of the job is kept there. Without it, `clyote validate` refuses the Pipeline with `CLY-SOURCE-DESTINATION-INCOMPATIBLE`. Set `control`, or load the stream into another destination. A [`files` source](../sources/files.md) is always incremental, so it needs `control` as well.

## Incremental streams and the control location

The control location is an object store or a directory of another destination type (`gcs`, `s3`, `azure_blob` or `local`), or a [PostgreSQL server](pubsub.md#a-control-location-in-postgresql) (`postgres`): the stores that have a conditional write. It holds what a run needs to read from where the last one stopped and to keep two runs of one connection apart:

- the commit pointer, which carries the committed cursor of every incremental stream;
- the run lease, which only one run of the pipeline holds at a time and which a competing run finds held (the run ends with `pipeline_active`);
- one receipt for each attempt of a run, under the prefix `kafka-commits`, which tells a later reader what the run sent.

The run checks its cancellation and the time left before each batch, sends no further batch once the run is cancelled or that time is spent, and cuts the timeout of each call to the time left. A spent budget ends the run with `destination_write_failed`, and a cancel ends it as cancelled. The batches already acknowledged stay in the topic and the cursor stays where it was.

The messages a run holds until it sends them count against the run's memory budget, as they do for the other destinations that buffer a run.

The topic is written first and the pointer second. The pointer carries the cursor and the receipt in one conditional write, so a cursor never moves without the receipt, and never moves for a run that did not finish its batches. A run that finds a cursor reads the source from it. A run with no new records moves no cursor. A cursor written for another cursor field or kind is refused with `cursor_identity_mismatch`.

With a `control` location, a stream keeps appending to the topic of its first committed rows. A document that names another one (`topic`) is refused before the source is read and before anything is sent, with `CLY-COMMIT-APPEND-IDENTITY-MISMATCH`, in a message that names the stream and both targets. Put the former setting back, or run `clyote reset state pipeline <pipeline>.<stream>`: the next run then reads that stream from the start and writes it to the new target.

## Delivery is at-least-once

A run is not one atomic write. The messages of a stream are sent in batches, one request to one partition for each batch, and a topic has no way to take a batch back. The commit rule is the one rule that holds: **the run state is committed only after the brokers acknowledged every message of every batch.** A batch counts as acknowledged only when the client reports one offset for each message of it.

A duplicate appears in these places, and no other:

- **A batch the brokers did not acknowledge.** The request may have reached the log although the answer did not come back (a timeout, a lost connection). The run ends as `destination_write_failed`, and the batches before it, and perhaps this one, stay in the topic.
- **A request the client repeats.** The client retries a connection error by itself, and without an idempotent producer the broker cannot tell the repeat from a new request, so one batch can be in the log twice although the run succeeded.
- **A pointer write that fails after the last acknowledgement.** The batches stay in the topic and the cursor stays where it was. A retry of that run (the same run identifier) reads the same range and sends the same messages again; it derives the same record IDs, so `_clyote_raw_id` tells a consumer the repeat.
- **A run that ends failed.** With a `control` location, a failed run is final: the cursor stays, and the next run is a new run. It reads the same range and sends it under new record IDs, because the record ID is scoped to the run. A consumer must then tell a repeat by the key of the record.
- **A lost answer to the pointer write.** The destination cannot tell whether the cursor moved. The run ends with `commit_outcome_unknown`, as every destination with a commit pointer does, and the next attempt reads the receipt to decide. The batches are already in the topic either way.

A consumer therefore deduplicates on the key of the message together with the control columns of its value: within the retries of one run, on `_clyote_raw_id`; across runs, on the key, keeping the message with the greatest `_clyote_generation_id`. A topic with `cleanup.policy=compact` keeps the last message of each key and does this on its own for keyed messages. The control location bounds a repeat to the run that did not finish; it does not remove it.

## Control column values

The destination keeps no state of a stream, so the control values come from the run, by the rule in the [output contract](../output-contract.md#destinations-without-a-commit-pointer): `_clyote_generation_id` is the start instant of the run in Unix milliseconds in the high bits joined to 20 bits of a digest of the connection and run identifiers in the low bits, the same for every message of a run, and it is never left out. `_clyote_extracted_at` is the reading of the run's clock when the run starts. `_clyote_loaded_at` is the reading when the load begins, never earlier than `_clyote_extracted_at`. A retry of a run sends the same record IDs under a new generation and load timestamp, so a consumer drops repeats by `_clyote_raw_id` and not by generation.

## Message identity for deduplication

`_clyote_raw_id` is a UUID derived from the pipeline, the run, the stream and the position of the record in the stream. The attempt and the clocks are not part of it, so a retry of the same run that reads the same records in the same order sends the same IDs. The record ID is scoped to the run: another run of the same connection sends the same source records under new IDs, because a full refresh is a new copy of the data. To recognise a record across runs, use the key.

## Schema drift

A message is JSON and has no typed columns, so the destination declares no `schema_drift` values, and `clyote validate` refuses a policy key. See [Schema drift](../schema-drift.md#destinations-that-cannot).

## Tests

The unit tests cover the settings and their refusals, the message mapping, the partition function and the batching. The run tests (`adapters/kafka/tests/incremental_run.rs` and `conformance.rs`) put a recording stand-in behind the producer port and prove the commit order, a resume from the cursor, the unacknowledged batch, a lost pointer write, a competing run and a cancel. `adapters/kafka/tests/broker.rs` writes to a real broker and reads the messages back: one keyed message for each record with its headers, `gzip` and `snappy`, messages without a key spread over three partitions, a topic that does not exist, and an address where no broker listens. Its tests are ignored by default, and `dev/scripts/test-kafka-local.sh` starts a disposable Redpanda container for them (`--local-podman`) or uses one named by the environment (`--external`). They ran against Redpanda v24.3.7 over a plain loopback connection. Not run against any broker: Apache Kafka itself, a managed service, TLS, SASL, an incremental run with its `control` location, and a broker that stops during a run. The page keeps the destination experimental.
