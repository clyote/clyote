# hubspot source

Reads the contacts, companies, deals and owners of a HubSpot account. Read only. It is a bundled manifest of the `api` type.

Experimental: written from the public documentation, never run against the live service. The check of its requests and rows is against synthetic answers, in [clyote-sources](https://github.com/clyote/clyote-sources).

Sign-in is a service key of the account with read scopes for those objects (`access_token`). `clyote show manifest hubspot` prints the manifest's description, with its settings, limits and streams.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest hubspot[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.3.1 | 2026-12-22 | The first published version. |
| 0.1.1 | 0.3.1 | 2026-12-25 | The same streams; the description and the setting speak of service keys instead of private apps. |
| 0.1.2 | 0.3.1 | 2026-12-25 | The names of an owner are `firstname` and `lastname`, as those of a contact, so databases that do not tell `firstName` from `firstname` take every stream in one Pipeline. |
