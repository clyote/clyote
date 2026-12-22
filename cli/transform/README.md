# clyote-transform-cli

The `clyote transform` commands: `clyote transform run` applies a pipeline's transform stage to Parquet under a GCS prefix or to what Clyote committed to GCS or a local directory, and `clyote transform develop` runs one SQL file over a local Parquet file.

This crate is a part of [Clyote](https://github.com/clyote/clyote-cli), published so that `cargo install clyote` can build the command. It has no stability promise: its interface changes between releases without notice. Depend on the `clyote` command, not on this crate.
