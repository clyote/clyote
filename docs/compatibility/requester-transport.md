# Request transport controls

A manifest sets the time limits of a request with `timeout_seconds`, the total of one attempt, or
with `timeout`, the same limits one by one. The core checks them offline, carries them with the
request, and the HTTPS adapter applies them. Retry, checkpoint and publication behavior do not
change with them.

| Manifest field | Accepted value | When omitted |
|---|---|---|
| `timeout_seconds` | Whole seconds, 1 to 300 | 300 |
| `timeout.connect_seconds` | Whole seconds, 1 to 300 | 10 |
| `timeout.read_seconds` | Whole seconds, 1 to 300 | No read limit: only the total applies |
| `timeout.total_seconds` | Whole seconds, 1 to 300 | 300 |

Give `timeout_seconds` or `timeout`, never both. Each may stand at the top of the manifest or on a
stream, and a stream's own replaces the top-level one. No manifest field sets TCP keepalive: the
client keeps its defaults.

```yaml
timeout:
  connect_seconds: 5
  read_seconds: 30
```

The total limit holds for the whole exchange,
including the response body. The core bounds it by the remaining run budget;
cleanup retains its shorter existing budget. A large manifest setting never
extends those limits. Connection and read failures use existing safe transport
errors and retry rules. Failure before durable publication retains the prior
committed checkpoint.

## Timing and platform boundaries

The locked reqwest 0.13.5 read timer starts when the request starts, including
connection/TLS and the wait for complete response headers. Partial header bytes
do not restart that timer. After headers, successful body frames restart it;
this is not a timer reset on every socket byte. A body making progress can take
longer than one read interval, while the total timeout still bounds the request.
Delayed caller polling can also consume time between frames.

No exact phase-timing parity with other HTTP clients is claimed.

## Request paths and injected transports

Each requester has its own policy, including pagination/retries, async
creation/polling/download/abort/deletion, schema/property fetchers and
the `login` request of `auth.type: session_token`. Internal OAuth requests
retain their defaults; they do not inherit a data requester's policy.

Custom `HttpPort` implementations default to accepting only unspecified options.
They must explicitly implement `supports_transport_options` to advertise the
controls they actually honor. Clyote checks the reachable compiled requesters
and actual worker handles before source-secret resolution or source/auth HTTP,
and checks requests again at dispatch. Dynamic discovery checks its compiled
template probes before executing the resolver. A custom transport that creates
different capabilities in later forks can still reject final execution after
discovery; no data execution then begins.

Rust callers constructing `HttpRequest` must now supply `transport`, normally
`Default::default()` for synthetic requests. Wrappers copying an existing request
must preserve its policy. The adapter shares a cache of at most eight retained
configured clients across worker handles; in-flight responses can keep an
evicted client alive until their reads finish. Root certificates, the scheme
rule (HTTPS, and plain HTTP only for the hosts a source lists in `network.insecure_http_hosts`, see
[egress](../operations/egress.md#plain-http-for-named-hosts)), disabled redirects/proxies and disabled implicit decompression apply to
every cached client.

Eviction retires clients off the request path through one process-wide worker and
an eight-entry queue. A full queue refuses a new policy without dropping the
cached client on the caller thread; in-flight readers pin retired clients until
their work ends. Destroying the entire adapter can still wait on ordinary
reqwest client teardown; the bounded retirement mechanism protects eviction
during requests.

The locked blocking response implementation needs an active Tokio timer context
when a configured read timer is polled. One lazy, single-worker timer runtime is
shared by the adapter's handles and retained by active response readers. Omitted
read settings create no such runtime. Tokio was already locked in the workspace;
no dependency version changed. Final timer ownership uses nonblocking shutdown,
including when a Send response is dropped inside an async task.

## Evidence and references

Core fixtures in `core/core/tests/unit/execution/tests/requester_transport.rs` and
`core/core/tests/response_wait_contexts.rs` cover validation, request propagation, capability refusal
and failed-publication visibility. Adapter tests in
`core/http/tests/unit/tests/policy_tests.rs` use actual local TLS peers for stalled
handshake/headers/body, progress, total timeout, roots and worker reuse. These
are local caller evidence, not real-provider or kernel socket-option proof.
Final commands/results belong to the
implementation spec.

Primary sources:

- Locked reqwest sources: `async_impl/client.rs` (`read_timeout`, pending-request timers), `async_impl/body.rs` (frame timeout reset), and `blocking/client.rs` (`From<ClientBuilder>`). The async builder converts to the existing blocking client; the shared timer context above supports its existing body polling.
