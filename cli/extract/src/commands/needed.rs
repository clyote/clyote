//! Which secrets each command of this surface needs, so that every one with no value is named
//! before the command sends anything. A secret the command will not read is left out.
use std::path::Path;

use clyote_core::transform::{Tool, stages};
use clyote_core::{LoadScope, ValidatedConfiguration, ValidationFailure};
use clyote_runtime::needed_secrets::{
    NamedSecret, missing, of_destination, of_model, of_records, of_source, of_source_values,
    of_stage_destination,
};
use serde_json::Value;

use super::ask_key::{self, Owners};

/// The address of each target of `notify`. It stands here and not with the others because the
/// binaries of the stages link that module and send no notice.
fn of_notify(document: &Value) -> Vec<NamedSecret> {
    clyote_core::notify::targets(document)
        .into_iter()
        .enumerate()
        .map(|(index, target)| NamedSecret {
            place: format!("`notify[{index}].url`"),
            reference: target.url,
        })
        .collect()
}

/// The code of a command that reads the source and does not run.
const SOURCE_CODE: &str = "CLY-EXECUTION-SECRET";
/// The code of a run that cannot start.
const RUN_CODE: &str = "CLY-SECRET-BACKEND-UNAVAILABLE";

/// The document of the Pipeline at `pipeline` and what an offline load makes of it. `None` for one
/// that does not load: the command's own load says why.
fn loaded(pipeline: Option<&Path>) -> Option<(Value, ValidatedConfiguration)> {
    let path = super::selected_pipeline(pipeline).ok()?;
    crate::register_for_validation().ok()?;
    let loaded = clyote_core::load_pipeline_for_source(&path, LoadScope::Selected, None).ok()?;
    let document = clyote_core::read_document_value(&path, "pipeline").ok()?;
    let document = clyote_core::settings::written_beside(&path, document);
    Some((document, loaded))
}

/// What `sample` and the other commands that read records without writing them need: the secrets
/// of the source and the key of `protect`. They write to no destination, so they ask for none of
/// its secrets.
pub(crate) fn to_read(pipeline: Option<&Path>) -> Option<ValidationFailure> {
    let (document, loaded) = loaded(pipeline)?;
    looked(
        &of_records(&loaded.plan),
        &Owners::of(&document),
        SOURCE_CODE,
    )
}

/// Ask a person for what has no value, then name what still has none.
fn looked(
    needed: &[NamedSecret],
    owners: &Owners,
    code: &'static str,
) -> Option<ValidationFailure> {
    ask_key::for_needed(needed, owners);
    missing(needed, code)
}

/// What `list streams` needs: it asks the source what it has and reads no record.
pub(crate) fn to_discover(pipeline: Option<&Path>) -> Option<ValidationFailure> {
    let (document, loaded) = loaded(pipeline)?;
    looked(
        &of_source(&loaded.plan),
        &Owners::of(&document),
        SOURCE_CODE,
    )
}

/// What `detect schema` and `detect pagination` need: the secrets of the source side they read
/// with, as the loader takes it.
pub(crate) fn to_probe(source: &Value) -> Option<ValidationFailure> {
    looked(
        &of_source_values(source),
        &Owners::of_source(source),
        SOURCE_CODE,
    )
}

/// [`to_probe`] that asks nothing, for the look of `create`, which has its own questions.
pub(crate) fn unset_of(source: &Value) -> Option<ValidationFailure> {
    missing(&of_source_values(source), SOURCE_CODE)
}

/// What one `check` will reach.
pub(crate) struct Reached {
    pub(crate) source: bool,
    pub(crate) destination: bool,
    /// The model servers of the enrich stages that take a key.
    pub(crate) models: bool,
    pub(crate) notify: bool,
}

/// What `check` needs for the sides it reaches.
pub(crate) fn to_check(pipeline: Option<&Path>, reached: &Reached) -> Option<ValidationFailure> {
    let (document, loaded) = loaded(pipeline)?;
    let mut needed: Vec<NamedSecret> = Vec::new();
    if reached.source {
        needed.extend(of_records(&loaded.plan));
    }
    if reached.destination {
        needed.extend(of_destination(&document));
        for tool in Tool::ALL {
            for stage in stages(&document, tool) {
                needed.extend(of_stage_destination(&document, tool, stage.id));
            }
        }
    }
    if reached.models {
        for stage in stages(&document, Tool::Enrich) {
            needed.extend(of_model(&document, stage.id));
        }
    }
    if reached.notify {
        needed.extend(of_notify(&document));
    }
    looked(&needed, &Owners::of(&document), SOURCE_CODE)
}

/// What a run needs: with `extraction` the secrets of the source; those of the destination, which
/// the extraction writes and each stage reads; and for each stage of `running`, the key of its
/// model and the secrets of a destination of its own.
pub(crate) fn to_run(
    pipeline: Option<&Path>,
    extraction: bool,
    running: &[(Tool, &str)],
) -> Option<ValidationFailure> {
    let (document, loaded) = loaded(pipeline)?;
    let mut needed = Vec::new();
    if extraction {
        needed.extend(of_records(&loaded.plan));
    }
    needed.extend(of_destination(&document));
    for (tool, id) in running {
        if *tool == Tool::Enrich {
            needed.extend(of_model(&document, id));
        }
        needed.extend(of_stage_destination(&document, *tool, id));
    }
    looked(&needed, &Owners::of(&document), RUN_CODE)
}
