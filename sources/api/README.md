# api source

Reads an HTTP API described by a manifest. The manifest of the newest version is the reference example, for a made-up service at `example.com`.

Evidence: Tested.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest api[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.2.0 | 2026-12-18 | The first published version: the reference example of the `api` type. |
| 0.1.1 | 0.2.0 | 2026-12-22 | The same manifest written in block YAML: one key and one item per line. |
