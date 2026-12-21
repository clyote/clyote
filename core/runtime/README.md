# clyote-runtime

Shared runtime plumbing and post-commit publication for the clyote and clyote-transform binaries.

This crate is a part of [Clyote](https://github.com/clyote/clyote-cli), published so that `cargo install clyote` can build the command. It has no stability promise: its interface changes between releases without notice. Depend on the `clyote` command, not on this crate.
