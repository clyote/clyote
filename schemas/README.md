# Clyote JSON Schemas

These schemas describe the documents you write, so an editor can validate and complete them. A manifest (`kind: manifest`) describes one HTTP API. A Pipeline (`kind: pipeline`) holds the `source` block, which names a manifest of the bundle and binds its `config`, `secrets` and `network` rules, and the `destination` block, which names a destination type and binds its `config` and `secrets`; a `files` or `view` source names its own manifest document, `kind: files` or `kind: clyote-view`. The [glossary](../docs/reference/glossary.md) gives one term for each concept.

- `clyote-pipeline.schema.json`: a Pipeline document (`kind: pipeline`). It names itself with `id`, and holds the inline `source` and `destination` blocks. Each item of `streams` may carry the `schema`, `write_mode` and `date_partitioning` the stream is written with; `output` holds what applies to every stream, and is the only place for `prefix`, `table_prefix` and `raw_path`. A stream's `protect` hashes or drops its fields before they are written, under `output.protect_key` ([protect](../docs/operations/personal-data.md#protect-a-field-before-it-is-written)). A stream with no schema in the pipeline is written with the schema its manifest declares.
- `clyote-manifest.schema.json`: a manifest (`kind: manifest`). It declares only what `clyote validate` accepts: `core/core/tests/manifest_schema_coverage.rs` loads a manifest for every enum value and every optional field.
- `clyote-destination-manifest.schema.json`: the file of one destination type (`kind: destination_manifest`), embedded in the binary: what the type accepts in `destination.config` and `destination.secrets`.
- `clyote-view.schema.json`: the document of a `view` source (`kind: clyote-view`, `api_version: clyote/v1`), which the `source.manifest` of a Pipeline names; its origin is a GCS bucket or a local directory.
- `enrich.schema.json`: the `enrich` key of a Pipeline document: a map of named stages (`enrich: {<stage id>: ...}`). A stage names the stream it reads in `input`, writes its own tables under `outputs`, and keeps its own limits; `clyote-pipeline.schema.json` names the file with a `$ref` to the file next to it. `clyote validate` is authoritative for it.
- `transform-stage.schema.json`: the `transform` key of a Pipeline document: a map of named stages, each with `inputs`, `output` (placement and `schema_drift`), `limits` and `outputs.<table>.{sql,primary_key,order_by,schema}`. `clyote validate` is authoritative for it.
- `enrich-taxonomy.schema.json`: a taxonomy document (`kind: taxonomy`, `api_version: enrich/v1`), the versioned label set of a classification.
- `clyote-serve.schema.json`: a serve project (`kind: serve`), the Pipeline documents one `clyote serve --serve-project` hosts and the limits of the process. `clyote validate project FILE` is authoritative for it.
- `clyote-settings.schema.json`: the optional `settings.yaml` (`kind: settings`) beside `pipelines/` and `manifests/`, with the defaults the Pipelines of the folder share.
- `clyote-files.schema.json`: the document of a `files` source (`kind: files`, `api_version: clyote/v1`), which the `source.manifest` of a Pipeline names; see [files source](../docs/reference/sources/files.md).

## Editor setup

Add a modeline as the first line of a document. The path is relative to the document, so adjust `./` when the document sits at a different depth:

```yaml
# yaml-language-server: $schema=clyote-pipeline.schema.json
```

Use `clyote-manifest.schema.json`, `clyote-files.schema.json`, `clyote-view.schema.json`, `clyote-serve.schema.json` or `clyote-settings.schema.json` for the other files.

The schemas check shape only. `clyote validate` stays authoritative: it checks document links, stream declarations, secrets and the rules of each source and destination type.

## Versioning policy for `api_version`

Proposed policy, not yet decided by the maintainers. Every document carries `api_version`, and the only value today is `clyote/v1`; any other value is refused (`CLY-DOCUMENT-VERSION-INVALID`).

- **Within `clyote/v1`**, a change may only add optional fields, add enum values a reader may ignore, or relax a limit. A document that validated before still validates and keeps its identity hashes.
- **A breaking change** (removing or renaming a field, changing a default, tightening a rule, changing what a field means) needs a new value, `clyote/v2`. It is announced in `CHANGELOG.md` before it ships.
- **The reader of `clyote/v2`** also reads `clyote/v1` for at least one release and says so in `clyote validate`. Write the newer document; the reader accepts the older one until that period ends.
- **A schema file** under `schemas/` is regenerated with the code that reads it and changes in the same commit.
