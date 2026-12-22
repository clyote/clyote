# clyote-enrich-engine

The Clyote Enrich enrichment contract: parses the Pipeline document's enrich stage and the taxonomy document, names the output columns, checks the declared table schemas and computes the digests. The library reads no file and opens no connection.

This crate is a part of [Clyote](https://github.com/clyote/clyote-cli), published so that `cargo install clyote` can build the command. It has no stability promise: its interface changes between releases without notice. Depend on the `clyote` command, not on this crate.
