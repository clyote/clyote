# jira source

Reads the issues, projects, users, fields and statuses of a Jira Cloud site. Read only. It is a bundled manifest of the `api` type.

Experimental: written from the public documentation, never run against the live service. The check of its requests and rows is against synthetic answers, in [clyote-sources](https://github.com/clyote/clyote-sources).

Sign-in is the e-mail of an Atlassian account and an API token of it (`site`, `email` and `api_token`). `clyote show manifest jira` prints the manifest's description, with its settings, limits and streams.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest jira[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.3.1 | 2026-12-25 | The first published version. |
| 0.1.1 | 0.3.1 | 2026-12-25 | Every request asks from a day before the time it needs, because Jira reads it in the time zone of the account: a first load with `start_date` and a repair miss nothing. |
