# zendesk source

Reads the tickets, users, organizations, ticket metrics and satisfaction ratings of a Zendesk Support account. Read only. It is a bundled manifest of the `api` type.

Experimental: written from the public documentation, never run against the live service. The check of its requests and rows is against synthetic answers, in [clyote-sources](https://github.com/clyote/clyote-sources).

Sign-in is an OAuth client with the client credentials grant, made by an administrator (`subdomain`, `client_id` and `client_secret`). `clyote show manifest zendesk` prints the manifest's description, with the steps to sign in, its settings, limits and streams.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest zendesk[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.4.2 | 2026-12-25 | The first published version. |
