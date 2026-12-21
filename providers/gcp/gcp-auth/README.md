# clyote-gcp-auth

What every Google Cloud adapter shares: the ADC token provider and its port, the lazily built blocking runtime, and the loopback endpoint check.

This crate is a part of [Clyote](https://github.com/clyote/clyote-cli), published so that `cargo install clyote` can build the command. It has no stability promise: its interface changes between releases without notice. Depend on the `clyote` command, not on this crate.
