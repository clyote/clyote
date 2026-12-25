# google-analytics source

Reads six daily reports of one Google Analytics 4 property, through the Data API. Read only. It is a bundled manifest of the `api` type.

Experimental: written from the public documentation, never run against the live service. The check of its requests and rows is against synthetic answers, in [clyote-sources](https://github.com/clyote/clyote-sources).

Sign-in is a service account with a JSON key, added to the property as a Viewer (`property_id`, `start_date` and `service_account_key`). `clyote show manifest google-analytics` prints the manifest's description, with the steps to make the key, its settings, limits and streams.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest google-analytics[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.4.4 | 2026-12-25 | The first published version. |
