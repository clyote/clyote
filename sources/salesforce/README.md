# salesforce source

Reads the accounts, contacts, leads, opportunities, cases and users of a Salesforce org. Read only. It is a bundled manifest of the `api` type.

Experimental: written from the public documentation, never run against the live service. The check of its requests and rows is against synthetic answers, in [clyote-sources](https://github.com/clyote/clyote-sources).

Sign-in is the OAuth 2.0 client credentials flow of your own org (`my_domain`, `client_id` and `client_secret`). `clyote show manifest salesforce` prints the manifest's description, with its settings, limits and streams.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest salesforce[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.3.1 | 2026-12-22 | The first published version. |
| 0.1.1 | 0.3.1 | 2026-12-25 | The same streams; the description says how to make an External Client App. |
