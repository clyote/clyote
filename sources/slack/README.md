# slack source

Reads the channels, users and channel messages of a Slack workspace. Read only. It is a bundled manifest of the `api` type.

Experimental: written from the public documentation, never run against the live service. The check of its requests and rows is against synthetic answers, in [clyote-sources](https://github.com/clyote/clyote-sources).

Sign-in is the bot token of an app made for your own workspace (`bot_token`). Messages are read only of the channels the app was added to. `clyote show manifest slack` prints the manifest's description, with its scopes, settings, limits and streams.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest slack[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.3.1 | 2026-12-25 | The first published version. |
