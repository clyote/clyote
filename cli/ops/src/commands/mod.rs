//! One module per operator command, plus the pipeline loading the commands share.
pub(crate) mod attachments;
pub(crate) mod clean;
pub(crate) mod export;
pub(crate) mod flat_parts;
mod gc;
pub(crate) mod history;
pub(crate) mod iceberg;
pub(crate) mod repartition;
#[cfg(any(test, feature = "gcs"))]
mod repartition_plan_file;
#[cfg(feature = "gcs")]
mod repartition_refusal;

use std::path::Path;

use clyote_runtime::exit::{EXIT_NOT_STARTED, Exit};

/// Refuse a destination type that the operation does not support. The check reads the document's
/// type, so it runs before any client is built and before any network call. The output names the
/// type and carries the registered code.
#[cfg_attr(not(any(feature = "gcs", feature = "local")), allow(dead_code))]
pub(crate) fn refuse_destination_type(json: bool, destination_type: &str) -> Exit {
    let code = clyote_core::destinations::OPERATION_UNSUPPORTED;
    // The diagnostic with its code is on stderr in both modes; with `--json` stdout also holds the
    // document.
    eprintln!(
        "{}",
        clyote_runtime::view::failure_lines(
            code,
            format!("Operation refused for destination type {destination_type}: {code}"),
        )
    );
    if json {
        clyote_runtime::outln!(
            "{}",
            clyote_core::diagnostic_registry::with_hint(serde_json::json!({
                "code": code,
                "destination_type": destination_type,
            }))
        );
    }
    Exit::code(EXIT_NOT_STARTED)
}

/// Print a text failure on standard error: the first block (the command's own line, which holds
/// the code), the lines of the diagnostics, the registry action of each code under its first line,
/// and the line that names `clyote explain`. JSON forms and standard output do not come through
/// here.
#[cfg_attr(not(any(feature = "gcs", feature = "local")), allow(dead_code))]
pub(crate) fn eprint_failure(first: String, code: &str, diagnostics: &[clyote_core::Diagnostic]) {
    let lines = diagnostics
        .iter()
        .map(|diagnostic| (diagnostic.code, format!("{}\n", diagnostic.line())));
    eprint!(
        "{}",
        clyote_core::diagnostic_stderr_text(std::iter::once((code, first)).chain(lines))
    );
}

/// Load the Pipeline document a command names, with the Source and Destination documents it
/// links.
#[cfg_attr(not(any(feature = "gcs", feature = "local")), allow(dead_code))]
pub(crate) fn load_pipeline(
    pipeline: Option<&Path>,
) -> Result<clyote_core::ValidatedConfiguration, clyote_core::ValidationFailure> {
    // Idempotent; as in `clyote`, a caller outside `main` loads with the adapters registered.
    clyote_runtime::load::load_pipeline(pipeline, crate::register::register_destinations)
}

/// The place the `control` block of the Pipeline names, opened for a command that reads or
/// writes what its runs keep. `None` when the records are beside the data.
#[cfg(feature = "gcs")]
pub(crate) fn declared_control(
    loaded: &clyote_core::ValidatedConfiguration,
) -> Result<Option<clyote_core::destinations::DeclaredControl>, &'static str> {
    clyote_core::destinations::declared_control(
        &loaded.pipeline_id,
        &loaded.destination_type,
        &loaded.destination_bytes,
        &mut clyote_runtime::composition::LazySecrets::default(),
        clyote_core::destinations::ControlAccess::ReadWrite,
    )
}

/// Refuse the data of `pipeline_id` when it is of another output contract than this build's,
/// before a command rewrites, deletes or prints it. Nothing is written.
pub(crate) fn check_contract(
    store: &mut (impl clyote_core::commit::CommitControlPort + ?Sized),
    pipeline_id: &str,
) -> Result<(), &'static str> {
    let timeout = std::time::Duration::from_secs(30);
    clyote_core::commit::check_current_contract(store, pipeline_id, timeout)
        .map_err(|failure| failure.safe_code())
}

/// Require that the pipeline has a commit pointer under the store's hidden root (the prefix the
/// documents or `--prefix` name). A missing one is printed and refused: an operator command never
/// treats a pipeline it cannot find as new.
#[cfg(feature = "gcs")]
pub(crate) fn require_existing(
    store: &mut clyote_gcs::GcsObjectStore,
    pipeline_id: &str,
) -> Result<(), clyote_gcs::PipelineLookup> {
    let location = store.control_location();
    clyote_gcs::require_pipeline(
        store,
        &location,
        pipeline_id,
        std::time::Duration::from_secs(30),
    )
    .inspect_err(|missing| eprintln!("{missing}"))
}
