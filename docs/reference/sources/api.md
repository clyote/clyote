# HTTP API (`api`) source

The `api` source type reads an HTTP API described by a manifest. Any API is a source once a manifest describes it; Clyote never executes custom code from a manifest.

- [Create a manifest from documentation](../../operations/create-a-manifest.md): `clyote create manifest`, `create manifest NAME --from-openapi FILE` and the MCP prompt `create_manifest`.
- [Manifest reference](../clyote-manifest.md): authentication, pagination, record path, cursor and schemas.
- [Streaming forms](../streaming-webhooks.md) and [gRPC streaming](../streaming-grpc.md): reading a stream where an API offers one.

## At a glance

| Fact | api |
|---|---|
| Status | Tested. |
| Cargo feature | `http` (default build) |
| Sync modes | `full_refresh`; `incremental` by the cursor a manifest stream declares. |
| Change capture | No. Where an API offers a stream, a manifest stream can read it (server-sent events, NDJSON, WebSocket, webhooks, gRPC); those forms are experimental and `incremental` only. |
| What a stream is | One stream of a manifest: an API resource, such as a list endpoint. |
| Required settings | A manifest: `base_url`, `auth` and `streams`. The Pipeline names it by id. |
| Against a real server | The tests run against loopback servers. Those that read a public API are ignored unless asked for: the README's quickstart reads GitHub, and others read PokeAPI. |
