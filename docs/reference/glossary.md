# Glossary

One term for each concept. This page is a review rule: a change to a schema, a command, a flag, a diagnostic, a file name or a document uses the term in the first column and none of the terms in the last column. [CONTRIBUTING.md](../../CONTRIBUTING.md#vocabulary) says how the rule is enforced.

| Term | Definition | Do not use |
|---|---|---|
| **manifest** | A `kind: manifest` document: the declarative description of one HTTP API. This is the only meaning of the word in the product. In commands the word is `source` (`show source`); `manifest` is taken there as a synonym that help does not teach. | native manifest, source manifest, declarative manifest, run manifest, project manifest, destination manifest |
| **source** | Where records come from: one API or one database. It is the word of the commands (`create source`, `sample source`, `list sources`), where a name always has its kind in front of it. In a pipeline, the `source` block: the manifest it reads, with its `config`, its `secrets`, its `network` rules and its `budget_group`. | source document; adapter document |
| **destination** | The `destination` block of a pipeline: the type of destination that records land in, with its `config` and its `secrets`. | destination document; destination configuration, destination manifest |
| **pipeline** | A `kind: pipeline` document: it holds a source and a destination, selects streams, and sets how they are written, the schedule and the limits. It is identified by `id`. | project, configuration or connection as a name for it; `config_id` |
| **type** | The variety of a source (`api`, `postgres`, `mysql`, `files`, `view` and the others of the [source types](sources/README.md)) or of a destination (`gcs`, `local`, `bigquery`, `sheets` and the others of the [destination types](destinations/README.md)). | adapter, family, connector |
| **stream** | A collection of records of one shape that a source offers. | stream descriptor |
| **sync mode** | How a stream is read: `full_refresh` or `incremental`. | source mode |
| **write mode** | How a stream is written: `append`, `overwrite`, `append_deduped` or `overwrite_deduped`. What each promises on any destination is stated once, in [Write modes: one contract](delivery-guarantees.md#write-modes-one-contract). | destination sync mode |
| **record_as** | The key of a `destination` block that says which columns a record becomes: `json`, `fields` or `flat`, described in [How a record becomes columns](record-as.md). | layout; `nested` as one of its values |
| **cursor field** | The record field that orders an incremental read. | |
| **state** | The saved position of each stream of a pipeline. | cursor state, cursor checkpoint; checkpoint as a synonym of state |
| **control records** | What a destination keeps to run a pipeline again: the commit pointer with the state, the run lease, the run records and the history. A `control` block names another place for them. | run state, control state |
| **commit** | The atomic publication of what a run read, together with the state. The file that holds it is the commit pointer, a name used only where the storage layout is documented. | |
| **run** | One execution of a pipeline. | invocation |
| **attempt** | One try inside a run. | |
| **run record** | The JSON record of a run, written in the destination. | run manifest |
| **sample** | A few pages of each stream, read from a source into a folder of this machine, to look at rows. It is not all the data. `run pipeline --sample` takes one through a whole Pipeline ([Samples](cli.md#samples)). | |
| **sample area** | The folder that holds the samples: `.clyote/samples/` of a project, or `samples/` of the user's own folder. | |
| **config** | Two meanings, told apart by what stands beside the word. In a `source` or `destination` block: the values it is given, such as those a source gives to its manifest, validated by the manifest's `config_schema`. In **config location** and `publish config`: the files of a project that are published. | spec, connection specification; `--config` as a name for the pipeline a command takes |
| **project** | The folder that holds `pipelines/`, `manifests/` and, when written, `settings.yaml`. `--dir` names it. **Bundle** is only for the files of a project in a bucket or in an image. | bundle for a folder on your machine |
| **settings file** | The `settings.yaml` of a project: the defaults its Pipelines share. | |
| **config location** | Where commands read a project from when it is not the folder you are in: a folder, or the address it was published to. `--config-location` and `CLYOTE_CONFIG_LOCATION` name it. | |
| **config version** | One numbered publication of a project at a config location. It never changes, and one of them is current. | release, revision |
| **secret** | A sensitive value, always given by reference: `secrets` in the source, `secret: true` in the `config_schema`. | secret reference as the name of the field or of the concept, `secret_references` |
| **transform stage** | One entry of the `transform` key of a `kind: pipeline` document, a map from stage id to stage: the streams it reads and the SQL files that `clyote run pipeline` runs over the pipeline's committed rows, one output table each. The stage id names its state. | |
| **enrich stage** | One entry of the `enrich` key of a `kind: pipeline` document, a map from stage id to stage: the stream it reads, the operations that `clyote enrich` runs over each input row and the output tables that hold the results. The stage id names its state. | |
| **import** | To derive a draft manifest from an external description (`clyote create source NAME --from-openapi FILE`). | lower, overlay, adaptation, `manifest_policy`, legacy |

"Connection" is not a name for this document. It means a network or database connection (a TCP, TLS or HTTP connection, a database session) and nothing else: a source can have a connection to its API, a destination one to its database, and neither is the pipeline. The review rule here is the reverse of the old one, so no test bans the word; a use of "connection" for the document is a defect.

These words are not public terms. They remain, at most, as internal names in code: lower, graph, plan, overlay, family, port.

The adjective "native" is not used. There is one manifest format, so the word distinguishes nothing; a source type that ships in the binary is "built-in".

## What the tests check

`cli/extract/tests/support/vocabulary.rs` holds the rule as code, and the `vocabulary` test of each command-line crate reads the help of every command of its binary. `cli/extract/tests/vocabulary.rs` also reads every file in `schemas/` and the summary and action of every registered diagnostic, the text `clyote explain` prints. A test fails when one of them uses a term of the last column that a program can tell apart from ordinary English. The exact list is in the first file.

Left to review: words that are also everyday words (`project`, `configuration`, `spec`, `checkpoint`, `execution`), the names of diagnostic codes, the messages a command prints beside a code, and the pages under `docs/`.

The same tests fail when the name of another tool's manifest format appears in the help, in `schemas/` or in a diagnostic.
