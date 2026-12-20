# files source

Reads Parquet, CSV, JSON, JSONL, Avro, ORC and Excel objects under a `gs://`, `s3://` or `az://` prefix or a local directory. `clyote` reads it in a build with the `files` feature (and `gcs`, `s3` or `azure` for a store), and `clyote-transform run` reads it too.

Evidence: Tested.

Reference: [docs/reference/sources/files.md](../../docs/reference/sources/files.md)
