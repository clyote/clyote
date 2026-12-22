# Source types

One page per source type. Each page opens with the same fact table. The legend is the one of the [README](../../../README.md#what-is-supported): **Tested** ran in this repository's tests against the real engine or service, **Emulator-tested** ran end to end against a local emulator only, **Experimental** is implemented and tested against stand-ins.

Incremental reads need a cursor: a stream declares a `cursor_field`, or a database source reads its change log with `replication_method: cdc` ([change capture](../change-capture.md)).

| Type | Reads | Sync modes | Change capture | Status | Feature |
|---|---|---|---|---|---|
| [`api`](api.md) | An HTTP API described by a manifest | `full_refresh`, `incremental` (cursor) | none | Tested | `http` (default) |
| [`gtfs-realtime`](gtfs-realtime.md) | GTFS Realtime feeds (vehicle positions, trip updates, alerts); a shipped `api` manifest | `full_refresh`, `incremental` (header time) | none | Experimental | `protobuf` |
| [`postgres`](postgres.md) | Tables | `full_refresh`, `incremental` (cursor) | logical replication: Experimental | Tested | `postgres` |
| [`mysql`](mysql.md) | Tables | `full_refresh`, `incremental` (cursor) | binlog: Experimental | Tested | `mysql` |
| [`mssql`](mssql.md) | Tables | `full_refresh`, `incremental` (cursor) | Change Tracking: Experimental | Experimental | `mssql` |
| [`bigquery`](bigquery.md) | Tables | `full_refresh`, `incremental` (cursor) | `CHANGES()`: Experimental | Experimental | `bigquery` |
| [`duckdb`](duckdb.md) | Tables of a DuckDB file | `full_refresh`, `incremental` (cursor) | none | Tested | `duckdb` |
| [`sheets`](sheets.md) | One spreadsheet, one stream per tab, read-only | `full_refresh` | none | Experimental | `sheets` |
| [`files`](files.md) | Parquet, CSV, JSON, JSONL, Avro, ORC and Excel objects under a local directory, `gs://`, `s3://` or `az://` prefix | `full_refresh`, `incremental` | none | Tested (a local directory, `gs://`); `s3://` and `az://` against emulators only | `files`, with `gcs`, `s3` or `azure` for a store |
| [`view`](view.md) | Another pipeline's committed view; read by a transform stage | `incremental` | none | Tested | `view` |

**What a build reads.** The default build of `clyote` reads `api`, `files` (a local directory, `gs://`, `s3://` and `az://`), `bigquery`, `postgres`, `mysql` and `mssql`. `duckdb` and `sheets` are optional Cargo features, and a build without one refuses a Pipeline that uses the type with `CLY-TYPE-NOT-COMPILED` ([build features](../../operations/build-features.md)). A slim build without the transform and enrich stages also leaves out `files` and `view`. `view` is read only by the stages that `clyote run` runs.

## Versions of the official manifests

An official manifest (`kind: manifest`) is published in versions, and each published version is immutable. The version of a manifest moves independently of the version of Clyote: a new Clyote release does not change a manifest, and a new manifest version needs no release.

The published versions are served by the public repository `clyote/clyote-sources`, which holds `index.json` and `<id>/<version>/` at its root; its `CONTRIBUTING.md` says how to add an API. The `sources/` folder of the Clyote repository holds the versions of its own official manifests, byte for byte the same: the binary and its tests read them, and Clyote 0.2.0 downloads from there.

```text
sources/
  index.json                    every published version of every versioned id
  <id>/
    README.md                   the versions and what changed in each
    <x.y.z>/manifest.yaml       one published version; never edited after it is published
    <x.y.z>/<sidecar>           the other files of that version, if the manifest needs any
```

`sources/index.json` lists, for each id, its versions with `version`, `min_clyote` (the oldest Clyote that supports it), `date` and `files`: every file of the version as `path` (`<id>/<version>/<name>`, relative to `sources/`) and its own `sha256` (of the bytes of the file). `manifest.yaml` is always one of them. The Gate fails when the index and the files disagree, when a version is listed twice, when a version is not `x.y.z`, when a version folder holds a file the index does not list (or the index lists one that is missing), or when a version published on the base branch was changed or removed. To change a manifest, add a new version folder and a new entry; do not edit a published file. Put the same files and the same entry in `clyote/clyote-sources`.

`min_clyote` is set by whoever publishes the version, to the first Clyote release whose manifest schema accepts every field the manifest uses, and it is checked: `core/core/tests/schema_snapshot.rs` validates the manifest of each entry against `clyote-manifest.schema.json` as that release published it (the snapshots live in `core/core/tests/golden/schema-snapshot/<release>/`, see [release](../../operations/release.md#snapshot-the-schemas-of-the-release)) and fails when the schema refuses it, when the release has no snapshot and is older than the first one, or when the release does not exist yet. A manifest that adds a field in the working tree must name the release that adds it, or one after it. The check reads the schema only: a value the schema accepts and an older loader refused is not seen, so read the CHANGELOG of the releases between the old and the new `min_clyote`.

What a published version means is pinned too: `core/core/tests/golden/shipped-sources/<id>/<version>.json` holds, for each version of the index, its streams with their sync modes, primary key, cursor field and cursor meaning, the digest of each stream's schema and of its resolved definition, and the digest of the document the loader builds from the file. `core/core/tests/shipped_source_goldens.rs` compares them with what the loader makes of the file, so a Clyote change that reads an old version differently fails the Gate and prints the value. A new version adds its file the same way: the first run of the test prints it.

The versioned ids today are `api` (the reference example of the type), `pokeapi` and `gtfs-realtime`, which is an `api` source whose version holds two files: `manifest.yaml` and its `gtfs-realtime.pb` descriptor. The other folders of `sources/` are the manifests of the other source types (postgres, files and so on), which have no version of their own and are not in the index. The binary ships those of the types it reads: `list manifests` shows them and `create pipeline --source TYPE` copies one into the bundle.

`clyote list manifests` shows the versions the binary knows (`available`, and `versions` with `--json`) without a network. `clyote create manifest <id>[@<version>] --from-registry` downloads every file of one version into the bundle from the `main` branch of the public repository `clyote/clyote-sources` (so a new version reaches a running binary without a Clyote release; the version a binary takes by default is the newest whose `min_clyote` it meets), checks each file's SHA-256 against the index before writing any, and refuses to replace a file of the bundle without `--force`; see the [CLI reference](../cli.md#clyote-create-manifest---from-registry). The binary ships the newest version of each id it embeds (`sources/image-manifest-allowlist.sha256`), so a bundle made by `create pipeline` starts from that version.
