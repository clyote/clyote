# Egress: private hosts a source may reach

A run does not send a request to a private, loopback or local destination unless the
`source` block of the Pipeline names that host. A source request uses HTTPS unless the block also lists the host
for [plain HTTP](#plain-http-for-named-hosts). The network rules of a source live in one place,
the `network` block inside the `source` block of the Pipeline. This page covers the default refusal, the
`network.allow_hosts` field that lifts it for named hosts, and what the block means for the
pipeline's pin.

Status: the block is validated offline and read before a pipeline loads. The `run`
and `check` commands, a `--sample` included, apply the default refusal and honor the field. `clyote ops list attachments pipeline`
and `clyote ops copy attachments pipeline` refuse every private host in every build.

## What is refused by default

The policy in [core/http/src/egress.rs](../../core/http/src/egress.rs)
refuses a destination whose address or name falls in one of these classes:

- unspecified: `0.0.0.0` and `::`;
- loopback: `127.0.0.0/8` and `::1`;
- private: `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16` and IPv6 unique local `fc00::/7`;
- shared address space: `100.64.0.0/10`;
- link-local: `169.254.0.0/16` and `fe80::/10`;
- cloud metadata: `169.254.169.254`, `169.254.170.2`, the AWS IPv6 endpoint `fd00:ec2::254`,
  and the names `metadata`, `metadata.google.internal`, `instance-data` and
  `instance-data.ec2.internal`;
- multicast: `224.0.0.0/4` and `ff00::/8`;
- reserved and documentation ranges, and `240.0.0.0/4`, which includes `255.255.255.255`;
- local names: `localhost`, `*.localhost`, and any single-label name such as `intranet`.

An IPv4-mapped or NAT64 IPv6 address is classified by the IPv4 address it embeds.

## Where it applies

- The source: `url_base` and `path` in the manifest, and a source value such as
  `{{ config['host'] }}`.
- Provider-supplied URLs: asynchronous download targets and OAuth endpoints.

Databricks, Redshift, the Iceberg REST catalog, Pub/Sub, BigQuery as a destination and the model of `enrich` are often
reached through a private link, a VPN or on the same machine, so they accept a private or loopback address. They refuse
the cloud metadata and link-local addresses, also when a name resolves to one.

A source with no `network.allow_hosts` gets the default refusal for every host in those
places.

## Allow a host

Name the host in the `network` block of the Pipeline's `source` block:

```yaml
api_version: clyote/v1
kind: pipeline
id: orders-private

extract:
  source:
    manifest: orders-api
    network:
      allow_hosts:
        - intranet.example.com
        - 10.1.2.3
  destination:
    manifest: local
    config:
      format: parquet
  streams:
    - name: orders
      sync_mode: full_refresh
  output:
    write_mode: append
```

The `network` block belongs inside `source`. A `network` key beside `source`, under
`extract` or at the top of the Pipeline, is not a field and fails validation.

- The list holds at most 16 entries. Each entry is a DNS name or an IP address, with no
  scheme, port, path, brackets, wildcard or whitespace.
- Matching is exact. `intranet.example.com` does not allow `db.intranet.example.com`, and
  `*.example.com` is refused.
- Names are stored in lower case. Write an IPv6 address without brackets, for example
  `2001:db8::1`. Write an internationalized name in punycode.
- An allowed host skips the private, loopback, link-local, shared-address, local-name and
  other class checks above, by name and by the addresses its name resolves to.
- A cloud metadata name or address is refused even for an allowed host, and so is a listed name
  that resolves to a metadata address. No source is served from a metadata endpoint, so no
  field can allow one.
- An invalid entry fails validation with `CLY-EGRESS-ALLOW-HOSTS-INVALID` and the entry's
  path, for example:

  ```text
  CLY-EGRESS-ALLOW-HOSTS-INVALID [source] network.allow_hosts must be a list of at most 16 entries, each a bare DNS name or IP address with no scheme, port, path, wildcard or whitespace. at /network/allow_hosts/0
  ```

  The message never repeats the host.

## Plain HTTP for named hosts

**This is for proofs of concept, tests and private networks. Production should use HTTPS.**

HTTPS stays the default. A source request over `http://` is refused unless the `source` block lists
the host in `network.insecure_http_hosts`. The opt-in is per host, never a global switch, and it
sits beside `allow_hosts` in the same `network` block, because both describe how this one source
reaches its network and both are read before the pipeline loads.

```yaml
api_version: clyote/v1
kind: pipeline
id: assets-private

extract:
  source:
    manifest: assets-api
    network:
      insecure_http_hosts:
        - assets.example.internal:8080
      allow_hosts:
        - assets.example.internal
  destination:
    manifest: local
    config:
      format: parquet
  streams:
    - name: assets
      sync_mode: full_refresh
  output:
    write_mode: append
```

- The list holds at most 16 entries. Each is a DNS name or an IP address, with an optional port:
  `host`, `host:port`, `[ipv6]:port` or a bare IPv6 address. No scheme, path, wildcard or whitespace.
- Matching is exact. `assets.example.internal` does not allow `api.assets.example.internal`. An entry with a port
  allows that port only; an entry without one allows any port of that host.
- An invalid entry fails validation with `CLY-EGRESS-INSECURE-HTTP-HOSTS-INVALID` and the
  entry's path. The message never repeats the host.
- The list applies to every request of the source: data requests, authenticator and OAuth token
  requests, and asynchronous job requests.
- It changes the scheme a listed host may use and nothing else. A private or loopback host still
  needs `network.allow_hosts`. Destinations and control stores (GCS,
  BigQuery, Pub/Sub, the Iceberg REST catalog, Secret Manager) are not affected and
  stay HTTPS-only. A ClickHouse server on this machine has a setting of its own,
  [`allow_insecure_loopback`](../reference/destinations/clickhouse.md#configuration).

### The limits, printed every time

For a listed host:

- Credentials and data travel unencrypted, including the credentials of the authenticator. A
  secret in the URL path or query is visible on the network too.
- The identity of the server is not verified: whatever answers at the address is trusted.
- Anyone on the network path can read or change the requests and the responses.

`clyote validate` prints this block when the `source` block lists any host, and `--json` carries it as
`insecure_transport` (`insecure_http_hosts` and `warning`). `check`, `list streams` and
`run --sample` print the same block to stderr, never to stdout, so stdout holds only their output:

```text
Warning: plain HTTP is enabled (insecure_http_hosts). It is for a proof of concept, a test or a private network. Production should use HTTPS.
  Insecure host: assets.example.internal:8080
  Credentials and data sent to these hosts, including the credentials of the authenticator, travel unencrypted.
  The identity of the server is not verified: whatever answers at the address is trusted.
  Anyone on the network path can read or change the requests and the responses.
  Every other host still requires HTTPS, and redirects are never followed.
```

Every `run` emits one structured event, `clyote_insecure_transport`, at `WARNING` severity before
its first lifecycle event. It carries `run_id`, `pipeline_id`, `insecure_http_hosts` (the entries as
written, no URL, path, query or secret) and `insecure_transport_warning`. `serve` forwards it. The
`--json` result of the run carries `insecure_transport: true`, and the text result prints one line.

### What is refused

- An entry that is a cloud metadata name or address is refused at validation with
  `CLY-EGRESS-INSECURE-HTTP-HOSTS-INVALID`.
- `http://` for a host the list does not name is refused at validation:
  `CLY-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED`, with the path of the URL in the manifest. A URL
  rendered from the source's config is checked the same way.
- The rendered URL is checked again when each request is sent, because some URLs exist only then:
  an asynchronous download target, an OAuth endpoint. A URL that changes scheme or host to reach an
  unlisted one fails the run with `CLY-EXECUTION-INSECURE-HTTP-REFUSED`. Nothing is sent. A scheme
  other than `http` and `https` is refused the same way.
- A redirect is never followed, so a listed host cannot send a request anywhere else. An
  `https://` URL is never retried over HTTP.
- The refusal and the warning carry no secret. Redaction is unchanged.

The attachment backup (`clyote ops copy attachments pipeline`) never takes plain HTTP.

## A private certificate authority

A server whose certificate an authority of your own signed is refused until Clyote trusts that
authority. Trust it for [every connection of the process](#for-every-connection-of-the-process), or
for [one source](#for-one-source). Neither turns verification off.

### For every connection of the process

On Linux, the release image included, Clyote trusts the certificate authorities of the system. The
image holds those of its Debian base, in `/etc/ssl/certs/ca-certificates.crt`. Two variables name
others:

| Variable | Holds |
| --- | --- |
| `SSL_CERT_FILE` | A PEM file of certificate authority certificates. |
| `SSL_CERT_DIR` | A directory of PEM files. Every file in it is read; a directory inside it is not. |

**With either one set, Clyote trusts what they name instead of the system's authorities.** Put the
public authorities in the file too, or a public service is refused. On a Debian or Ubuntu machine,
this makes a file that holds both:

```sh
cat /etc/ssl/certs/ca-certificates.crt own-ca.pem > ca-bundle.pem
```

Mount `ca-bundle.pem` into the container and set `SSL_CERT_FILE` to its path there.

| Connection | Reads the two variables |
| --- | --- |
| HTTPS: sources, destinations reached over HTTP, bucket storage, secret managers, model providers, notification targets, OpenTelemetry export | yes |
| gRPC, the Google client libraries included | yes |
| PostgreSQL, Kafka and SQL Server: sources, destinations and control state | yes |
| MySQL | **no** |

The MySQL source and destination trust a list of public authorities that is compiled into Clyote.
Neither variable nor the system's authorities add to it, so a MySQL server whose certificate a
private authority signed is refused.

On macOS and Windows, HTTPS, PostgreSQL and Kafka ask the operating system and do not read the two
variables: add the authority to the keychain or to the certificate store. gRPC and SQL Server do
read them there, and then trust only what they name, so leave them unset.

`clyote mcp` hands both variables to the commands it starts (see [its safety rules](mcp.md#safety)).

### For one source

`network.extra_ca_file` is an absolute path to a PEM file of certificate authority certificates.
The certificates are added to the trusted roots for the `https://`, gRPC and WebSocket requests of
the source and for its [notification targets](notify.md). They do not reach the destination, a
database source or the other services of the run:

```yaml
api_version: clyote/v1
kind: pipeline
id: orders-private-ca

extract:
  source:
    manifest: orders-api
    network:
      extra_ca_file: /etc/clyote/private-ca.pem
  destination:
    manifest: local
    config:
      format: parquet
  streams:
    - name: orders
      sync_mode: full_refresh
  output:
    write_mode: append
```

- It adds roots and never turns verification off: the server's host name and the certificate's
  validity are still checked, and a certificate from an authority that is not in the file is still
  refused (`CLY-EXECUTION-HTTP-CERTIFICATE`). **No setting disables certificate verification.**
- It works in release builds.
- It is a field of the `source` block, not an environment variable, because the source client is built after
  the Pipeline is read. The `CLYOTE_PIPELINE_CONFIG_SHA256` pin covers the path, which is in the
  Pipeline, and not the content of the PEM file. Protect the file the way you protect the
  Pipeline document. The path is read when the run starts. A file
  that is missing, is not a regular file, is over 1 MiB or holds no certificate stops the run
  before any request, with `CLY-EXECUTION-CONFIGURATION`; the message names no path.
- A relative path is refused at validation (`CLY-EGRESS-EXTRA-CA-FILE-INVALID`).

## The pipeline pin

The `network` block is part of the Pipeline document, inside its `source` block. The
`CLYOTE_PIPELINE_CONFIG_SHA256` pin is the SHA-256 of the Pipeline document's bytes, so it
covers the block: adding or changing a network field changes the pin. It does not cover the
manifest file the block's source names, which `CLYOTE_MANIFEST_SHA256` pins, or the content of
the file `extra_ca_file` names. `run` checks the pin against the Pipeline bytes before it builds
the client, and again before any load request. Control who may write the Pipeline document and
the PEM file.

## Debug and release builds

A release build of the CLI always applies the refusal. A debug build (`cargo build` without
`--release`) checks no destination, so local fixtures can run against loopback hosts.

The test hook `CLYOTE_TEST_EGRESS_STRICT` makes a debug build refuse as a release build does.
It has no effect in a release build, and a production deployment must not set it. The
source's `network.allow_hosts` applies in both builds whenever the policy is strict.

The `run`, `check` and `list streams` commands read the allow list from the `source`
block of the Pipeline, before the pipeline loads. `clyote ops list attachments pipeline` and
`clyote ops copy attachments pipeline` build a strict client in every build, so they refuse every
private host even in a debug build.

## When a run refuses a host

A refused request fails the run with `CLY-EXECUTION-EGRESS-REFUSED`, and the message names the host. The
request is not sent, and it is not retried. To reach the host, add it to `network.allow_hosts` in the `source` block of the Pipeline.
Do not point the source at a different host to avoid the refusal.
