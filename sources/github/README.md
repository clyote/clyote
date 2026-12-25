# github source

Reads the repositories of one GitHub user or organisation, and the issues, pull requests, commits and releases of the repositories you name. Public ones need no account. It is a bundled manifest of the `api` type, and the one the README's quickstart and [Run locally](../../docs/operations/run-locally.md) load.

Evidence: Tested, as the `api` type, without a token. Reading with a token is not proven against GitHub. The tests of those guides that read the public GitHub API, without a token, are ignored unless asked for.

`clyote show manifest github` prints the manifest's description, with its settings, limits and streams.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest github[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.1.0 | 2026-12-25 | The first published version: the `repositories`, `issues`, `pull_requests`, `commits` and `releases` streams. |
