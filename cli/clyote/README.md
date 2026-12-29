# Clyote

Clyote loads data from APIs, databases and files into storage you own, checking the data contract on the way, and
follows the inserts, updates and deletes of a database (CDC, experimental). Then `transform` makes new tables with
SQL, and `enrich` classifies, summarises or transcribes rows with a model (experimental). One YAML file describes it
all; one command runs it and exits. An AI agent can write the source and the pipeline, and answer your questions about
the data (experimental). This crate is the `clyote` command.

```sh
cargo install --locked clyote
```

Release archives, the install script and the documentation are in [the repository](https://github.com/clyote/clyote).

The other `clyote-*` crates are parts of this command. They have no stability promise: depend on the command, not on them.
