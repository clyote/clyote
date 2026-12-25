# Names in the code

One idea has one word, and one act has one verb. The [glossary](../reference/glossary.md) wins over this page, and this page over the code that exists. Nothing a person uses is renamed for it: commands, flags, keys, columns, codes, files, tables, JSON fields and what is stored.

Two tests in `cli/extract/tests/architecture.rs` refuse the names that go: `functions_use_the_verb_of_their_act` and `short_names_stay_out_of_signatures_and_fields`. The rest of this page is a rule for review.

## Words for ideas

| Idea | Word | Not |
|---|---|---|
| a `kind: pipeline` document | `pipeline` | `connection`, `config`, `project` |
| a stage of `transform` or `enrich` | `stage` | `step`, `phase` |
| one execution | `run` | `invocation`, `exec` |
| one try in a run | `attempt` | `try` |
| the description of an API | `manifest` | `spec`, `descriptor`, `definition` |
| where rows go | `destination` | `dest`, `warehouse`; `target` is the table of a `MERGE`, `sink` the port that takes batches |
| where rows come from | `source` | `connector`; `origin` is the Pipeline a stage reads, `adapter` a crate |
| what an API returns | `record` | `item`; `row` is a line of a table |
| the saved position of a stream | `cursor` | `watermark`, `bookmark` |
| what Clyote keeps for itself | `control` | `state`, which is the cursors |
| a sensitive value | `secret` | `credential`, which is what a cloud login gives |
| what went wrong | `Error` for what `?` carries, `Refusal` for a no before the act, `Failure` for an outcome that is recorded | `fault`, `problem` |
| the most allowed | `limit`, `MAX_` in constants | `cap`; `budget` is what a run uses up |
| a check sum | `digest`, `sha256` when the format says it | `hash`, `checksum`, `fingerprint` |

## Verbs of functions

| Verb | Means | Not |
|---|---|---|
| `read` | get it from a disk, a store or a wire; may fail | `get_`; `load` is "read, check and join a Pipeline", `fetch` is for HTTP |
| `write` | put it there | `save_`, `persist_`, `store_` |
| `set` | change a value held in memory | `save_` |
| `open` | make a thing that is used after and then closed | `connect` is for a network connection |
| `build` | put a value together from parts, with no effect outside | `make_` |
| `create` | make a thing that exists outside: a file, a table | `build`, `make` |
| `parse` | text or bytes to a type; fails with where | `decode` is for binary and compressed forms |
| `check` | look, and say or refuse; no change | `verify` is for a digest or a signature, `validate` for documents |
| `delete` | outside: a file, an object, a row | `remove` is for a member of a collection, `drop` for SQL |
| `find` | may answer nothing (`Option`) | `lookup_`, `get_` |
| `render` | a value to text for a person | |
| `is_`, `has_` | gives a `bool`, with no effect | |
| `refuse` | builds or gives the refusal | |

A getter has no verb: `fn state(&self)`. A function that has an effect has one. `new` is the constructor of a type.

`get_` stays where the name is not ours: a method of a trait of another crate, and the name of a call of a cloud API.

## Short names

`args`, `env`, `auth`, `id`, `url`, `sql`, `len`, `max` and `min` are words here. `cfg`, `conn`, `ctx`, `opts`, `req`, `resp`, `stmt` and `val` are not: in a signature, a field or a typed `let`, write `config`, `connection`, `context`, `options`, `request`, `response`, `statement` and `value`.

## Tests

A test is named by a sentence that says what holds: `a_part_of_the_checked_file_is_never_another_file`. No `test_` in front, and no number of a story, a round or a task. Its file is named after what it tests.
