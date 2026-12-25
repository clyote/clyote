# notion source

Reads the rows of the data sources, the pages, the data sources and the users of a Notion workspace. Read only. It is a bundled manifest of the `api` type.

Experimental: written from the public documentation, never run against the live service. The check of its requests and rows is against synthetic answers, in [clyote-sources](https://github.com/clyote/clyote-sources).

Sign-in is the token of an internal connection (`token`). The connection sees only what was shared with it. `clyote show manifest notion` prints the manifest's description, with the steps to sign in, its settings, limits and streams.

The manifest names one version of the Notion API, 2026-03-11.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest notion[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.1.0 | 2026-12-25 | The first published version. |
