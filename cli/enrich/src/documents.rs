//! Loading the three documents of a pipeline, offline, with the registrations `clyote-enrich` needs.

use std::path::Path;

use clyote_core::{ValidatedConfiguration, ValidationFailure};
use clyote_runtime::load;

/// The destination type of a Cloud Storage bucket.
pub const GCS: &str = clyote_gcs::GCS_DESTINATION_TYPE;
/// The destination type of a local directory.
pub const LOCAL: &str = clyote_local::LOCAL_DESTINATION_TYPE;

/// Registers every destination of this build, the `clyote-view` and `files` sources over their
/// stores, and the source of each output run. Idempotent: configuration loading relies on it.
pub fn register() {
    // Every destination of this build, the Iceberg table rules, the secret syntaxes, and the
    // `clyote-view` and `files` sources, which read through the stores of those destinations.
    clyote_destinations::register().expect("destination registration rejected");
    // The source of each output run: the in-memory family that feeds the output tables.
    clyote_runtime::derived::family::register().expect("output source registration rejected");
}

/// Loads the pipeline document and the source and destination documents it links, offline.
pub fn load_documents_offline(
    pipeline: Option<&Path>,
    stage: Option<&str>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    load::load_stage(
        pipeline,
        clyote_core::transform::Tool::Enrich,
        stage,
        register,
    )
}
