//! The `transform` block of the Pipeline a companion reads.
//!
//! A Pipeline document holds a map of stages under `transform` (see [`stage`]); the block checked
//! here is the one stage's own block, which the stage is rebuilt into before it runs.
//!
//! The block names one SQL file per output table. Its inputs are the pipeline's streams, each read
//! as a named Arrow batch by the composition root. This module checks the block offline: it reads no
//! file and runs no query. The parser is always compiled, because both products read the block:
//! `clyote-transform` applies it, and `clyote run` starts it for every transform stage. This module
//! never decides whether a build runs the block: that belongs to each binary, so a Cargo feature
//! unified from another crate cannot change it.
//!
//! A binary that applies a valid block reads it with [`parse`] and runs each output through the
//! transform stage. The document holds stage maps only, and [`check_stages`] checks them; nothing
//! here checks a document's keys as one block.
//!
//! The `enrich` stages of `clyote enrich` are kept by the core as opaque values; `clyote-enrich-engine`
//! reads them.

mod block;
mod stage;
/// The checked block, for the composition root's run path.
pub use block::{MAX_OUTPUTS, TransformBlock, TransformOutput, order_column_is_typed, parse};
pub use stage::{
    Companion, Entry, Replacement, Step, Tool, check as check_stages, check_bundle,
    check_replacements, check_tables_written_once, companion, in_place, note_stage, origin_stage,
    own_store, reads_a_stage, remap_all, replaces_tables, retarget, run_order, select, shown_in,
    stages, strip_stages, unlabelled, writes_to,
};
/// Stages: the `clyote-transform` and `enrich` keys as maps from a stage id to a stage.
pub(crate) use stage::{inputs_of, origin_of_stage, stage_pointer};

use serde_json::Value;

/// The Pipeline document of a loaded configuration, as a JSON value. A loaded configuration keeps
/// the bytes of its documents as they were written, so they may be YAML as well as JSON; this reads
/// either, as the loader does. `None` when the bytes are not a document.
#[must_use]
pub fn pipeline_document(bytes: &[u8]) -> Option<Value> {
    crate::document::parse_document(bytes, "pipeline", std::path::Path::new("pipeline")).ok()
}

/// Whether the Pipeline file at `path` holds a stage, or may: also when there is none to read. A
/// table of a stage may name a landed file that no row of the extraction names any more, under
/// whatever column name its query gives it, so no collection removes the files of such a Pipeline.
#[must_use]
pub fn may_hold_stages(path: Option<&std::path::Path>) -> bool {
    path.and_then(|path| crate::documents::read_document_value(path, "pipeline").ok())
        .is_none_or(|document| {
            Tool::ALL
                .into_iter()
                .any(|tool| document.get(tool.key()).is_some())
        })
}
