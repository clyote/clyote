//! The output contract version a destination's data was written under, and the refusal to read or
//! write data of another version.
//!
//! The version of a pipeline's data is recorded in its control store, one immutable object per
//! version (`pipelines/<id>/output-contract/v<N>.json`, see [`super::record_output_contract_version`]).
//! A run records the current version before it writes anything, so the highest recorded version is
//! the version of the newest data. A control store with a commit pointer that holds data and no
//! record at all is of a contract this version does not read. A control store with no pointer, or
//! a pointer that holds nothing, is new.
//!
//! A run, a repair, a companion and a reader of committed rows take data of the current version
//! only: data of a newer one is refused with [`VERSION_NEWER`], and any other with
//! [`VERSION_MISSING`].
//!
//! The version read looks one version past the current one. A later version therefore records every
//! version from 3 up to its own, so that each earlier build finds the next one and refuses.
use super::{CommitControlPort, CommitError, RunFailure, valid_segment};
use crate::output_contract::CONTRACT_VERSION;
use std::time::Duration;

/// The code a run, a repair, a companion or a reader reports when the destination holds data and no
/// record of an output contract version this build reads: no version record at all, or only that
/// of an earlier one.
pub const VERSION_MISSING: &str = "CLY-CONTRACT-VERSION-MISSING";

/// The code a run, a repair, a companion or a reader reports when the destination holds data of a
/// newer output contract version than this build writes. Nothing is written: the hint says to
/// upgrade this binary to the release that wrote the destination.
pub const VERSION_NEWER: &str = "CLY-CONTRACT-VERSION-NEWER";

/// What a control store says about the data it describes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataVersion {
    /// No data has been written: the first run creates it under the current version.
    New,
    /// The data was written under this version.
    Version(u32),
    /// The control store holds data and no version record.
    Unrecorded,
}

impl DataVersion {
    /// The code that refuses this data, to a writer and to a reader alike: `None` for a new
    /// destination and for data of the current version.
    #[must_use]
    pub fn refusal(self) -> Option<&'static str> {
        match self {
            Self::New => None,
            Self::Version(CONTRACT_VERSION) => None,
            Self::Version(version) if version > CONTRACT_VERSION => Some(VERSION_NEWER),
            Self::Version(_) | Self::Unrecorded => Some(VERSION_MISSING),
        }
    }
}

/// `pipelines/<pipeline_id>/output-contract/v<version>.json`.
pub fn output_contract_version_path(pipeline_id: &str, version: u32) -> String {
    format!("pipelines/{pipeline_id}/output-contract/v{version}.json")
}

/// Read the version of the data of `pipeline_id`: the highest recorded version, else
/// [`DataVersion::Unrecorded`] for a pointer that holds data, else [`DataVersion::New`].
///
/// # Errors
/// `InvalidPipelineId`, `InvalidPointer` for a pointer this build cannot read, and the store's error
/// for a read that failed.
pub fn read_data_version(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: Duration,
) -> Result<DataVersion, CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    // The version above the current one first, so data a newer build wrote is not taken for older
    // data: the highest recorded version is the version of the data. A destination this build
    // writes answers on the second read (the first misses), on every run.
    for version in (1..=CONTRACT_VERSION + 1).rev() {
        if store
            .read(&output_contract_version_path(pipeline_id, version), timeout)?
            .is_some()
        {
            return Ok(DataVersion::Version(version));
        }
    }
    let Some(pointer) = super::read_pointer_snapshot(store, pipeline_id, timeout)? else {
        return Ok(DataVersion::New);
    };
    let holds_data = !pointer.streams.is_empty()
        || !pointer.external_streams.is_empty()
        || !pointer.cursor_states.is_empty()
        || !pointer.history.is_empty()
        || pointer.archive_head.is_some()
        || !pointer.terminal_outcomes.is_empty();
    if holds_data {
        Ok(DataVersion::Unrecorded)
    } else {
        Ok(DataVersion::New)
    }
}

/// Whether the destination of `pipeline_id` holds nothing yet, when its data may be written.
///
/// # Errors
/// `RunFailure::Execution(VERSION_NEWER)` for data of a newer version,
/// `RunFailure::Execution(VERSION_MISSING)` for data of any other than the current one, and the
/// store's errors.
pub(super) fn is_new_destination(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: Duration,
) -> Result<bool, RunFailure> {
    let version = read_data_version(store, pipeline_id, timeout)?;
    match version.refusal() {
        Some(code) => Err(RunFailure::Execution(code)),
        None => Ok(version == DataVersion::New),
    }
}

/// Refuse to write into data of another version than [`CONTRACT_VERSION`], and record the current
/// version before the first write of a new destination. Called by every run path before it claims
/// the pipeline.
///
/// # Errors
/// `RunFailure::Execution(VERSION_MISSING)` for data with no record of a version this build reads,
/// `RunFailure::Execution(VERSION_NEWER)` for data of a newer one, and the store's errors.
pub fn require_current_contract(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: Duration,
) -> Result<(), RunFailure> {
    if is_new_destination(store, pipeline_id, timeout)? {
        record_version(store, pipeline_id, CONTRACT_VERSION, timeout)?;
    }
    Ok(())
}

/// The check of [`require_current_contract`] without its write: refuse data of another version
/// than [`CONTRACT_VERSION`], and record nothing, so a destination that holds nothing is left as
/// it is. A derived run (`clyote-transform`, `clyote enrich`) calls it for its stage and for each
/// output pipeline `<stage>--<table>` before it reads, queries or calls a model, because the
/// nested run of an output reaches its own check only after that work is done. A command that
/// rewrites or deletes committed data, and `export`, call it before they read the data.
///
/// # Errors
/// `RunFailure::Execution(VERSION_MISSING)` for data with no record of a version this build reads,
/// `RunFailure::Execution(VERSION_NEWER)` for data of a newer one, and the store's errors.
pub fn check_current_contract(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: Duration,
) -> Result<(), RunFailure> {
    is_new_destination(store, pipeline_id, timeout).map(|_| ())
}

/// Record `version` in the control store: one immutable object. A record that already exists is
/// left as it is. Unlike [`super::record_output_contract_version`] a record that cannot be written
/// is an error, because data whose version is not recorded is refused.
///
/// # Errors
/// `InvalidPipelineId` and `StoreFailure` when the record is neither written nor already there.
pub fn record_version(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    version: u32,
    timeout: Duration,
) -> Result<(), CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let path = output_contract_version_path(pipeline_id, version);
    if store.read(&path, timeout)?.is_some() {
        return Ok(());
    }
    let bytes = serde_json::to_vec(&serde_json::json!({"version": version}))
        .map_err(|_| CommitError::InvalidPreparedOutput)?;
    match store.create_immutable(&path, bytes, timeout) {
        Ok(_) => Ok(()),
        Err(_) => match store.read(&path, timeout)? {
            Some(_) => Ok(()),
            None => Err(CommitError::StoreFailure),
        },
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit/contract_version/tests.rs"]
mod tests;
