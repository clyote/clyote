# clyote-transform-cli

The transform stages of Clyote: `clyote run pipeline` applies a pipeline's transform stage to Parquet under a GCS prefix or to what Clyote committed to GCS or a local directory, and `clyote run pipeline PIPELINE.STAGE --sample` runs one SQL file over a local Parquet file.

This crate is a part of [Clyote](https://github.com/clyote/clyote), published so that `cargo install clyote` can build the command. It has no stability promise: its interface changes between releases without notice. Depend on the `clyote` command, not on this crate.
