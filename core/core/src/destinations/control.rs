//! The commit control store of a destination, opened for the operator commands.
//!
//! A run writes its commit pointer, its lease and its run history to one control store, and where
//! that store lives depends on the destination type: an object store prefix, a local directory, a
//! database file, or tables of the destination's own database. `status`, `state` and `history` must
//! reach the same store the run wrote. The destination contract opens it
//! ([`super::DestinationContract::open_control`]), so no command keeps a list of types.
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, ObjectRef, VersionedObject,
};

use crate::execution::SecretBackend;

use super::{ControlLocation, ControlRequest, DestinationStore, StoreAccess};

/// What the caller will do with the store it asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlAccess {
    /// Inspect only. Opening the store creates nothing: a database without a control table opens as
    /// no store.
    ReadOnly,
    /// Write the pointer under the lease rule a run obeys (`state reset`, `history index`).
    /// Opening creates nothing: a store that does not exist yet opens as `Ok(None)`.
    ReadWrite,
    /// Write the pointer and initialize the control store if no run has made it yet (`state
    /// import`, which may seed cursors before the first run).
    CreateOrWrite,
}

/// Why a control store could not be opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlOpenError {
    /// This destination type registered no way to open its control store.
    Unsupported,
    /// The destination document or the control bucket is not usable. Carries the stable code.
    Invalid(&'static str),
    /// The store could not be reached or is not a control store of this destination.
    Unavailable,
}

impl ControlOpenError {
    /// The refusal of a command for the code a `control` location answered with.
    #[must_use]
    pub fn of_code(code: &'static str) -> Self {
        match code {
            "destination_connection_failed" => Self::Unavailable,
            code => Self::Invalid(code),
        }
    }
}

/// An open control store and a description of where it is, for messages that must say where the
/// pipeline was looked for.
pub struct ControlHandle {
    store: Box<dyn CommitControlPort>,
    location: String,
}

impl ControlHandle {
    pub fn new(store: impl CommitControlPort + 'static, location: impl Into<String>) -> Self {
        Self {
            store: Box::new(store),
            location: location.into(),
        }
    }

    /// Where the control records are, with no credential: a bucket and prefix, a directory, a file
    /// or a database schema.
    pub fn location(&self) -> &str {
        &self.location
    }
}

impl CommitControlPort for ControlHandle {
    fn object_namespace(&self) -> Option<&str> {
        self.store.object_namespace()
    }

    fn holds_former_name_store(
        &mut self,
        pipeline_id: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.store.holds_former_name_store(pipeline_id, timeout)
    }

    fn keeps_records_only(&mut self) {
        self.store.keeps_records_only();
    }

    fn recorded_elsewhere(
        &mut self,
        pipeline_id: &str,
        prefix: Option<&str>,
        adopt: bool,
        timeout: Duration,
    ) -> Result<Option<String>, CommitError> {
        self.store
            .recorded_elsewhere(pipeline_id, prefix, adopt, timeout)
    }

    fn records_lost(
        &mut self,
        pipeline_id: &str,
        prefix: Option<&str>,
        adopt: bool,
        timeout: Duration,
    ) -> Result<Option<String>, CommitError> {
        self.store.records_lost(pipeline_id, prefix, adopt, timeout)
    }

    fn refuse_other_data(
        &mut self,
        pipeline_id: &str,
        prefixes: &[Option<String>],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.store.refuse_other_data(pipeline_id, prefixes, timeout)
    }

    fn control_read_limit(&self) -> usize {
        self.store.control_read_limit()
    }

    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.store.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.store.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.store
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn confirm_place(&mut self, pipeline_id: &str, timeout: Duration) -> Result<(), CommitError> {
        self.store.confirm_place(pipeline_id, timeout)
    }

    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Duration, CommitError> {
        self.store.supervise_lease(now, timeout)
    }

    fn lease_remaining(&self, now: DateTime<Utc>) -> Option<Duration> {
        self.store.lease_remaining(now)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.store.verify_output(object, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.store.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.store.verify_outputs(objects, timeout)
    }

    fn collects_objects(&self) -> bool {
        self.store.collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.store.list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.store
            .delete_object_generation(path, generation, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.store.read_output(object, max_bytes, timeout)
    }
}

/// Whether the registered contract of `destination_type` opens its commit control store for the
/// operator commands and `serve`. Pure offline check: touches no network, file or secret.
pub fn supports_control_store(destination_type: &str) -> bool {
    super::registered(destination_type)
        .is_some_and(|registration| registration.contract.supports_control_store())
}

/// Whether the registered contract of `destination_type` writes its data and control records to
/// this machine's disk. Pure offline check.
pub fn keeps_control_on_this_machine(destination_type: &str) -> bool {
    super::registered(destination_type)
        .is_some_and(|registration| registration.contract.keeps_control_on_this_machine())
}

/// The `control` location a destination document declares, when it declares one that reads.
fn declared_location(destination: &[u8]) -> Option<ControlLocation> {
    let document = super::destination_document(destination)?;
    ControlLocation::parse(&document).ok().flatten()
}

/// Whether the control records of a destination can be opened: its type opens a control store, or
/// its document declares a `control` location. Offline.
pub fn has_control_store(destination_type: &str, destination: &[u8]) -> bool {
    supports_control_store(destination_type) || declared_location(destination).is_some()
}

/// Open the control store the run of `request.loaded` writes: through the contract registered for
/// its destination type, or, for a type whose target keeps no control records, at the `control`
/// location its document declares. `Ok(None)` is a control store that does not exist yet: no run
/// has initialized it, so there is no pipeline to inspect.
///
/// # Errors
/// [`ControlOpenError::Unsupported`] for a type that is unregistered, or that registered no opener
/// and declares no `control` location.
pub fn open_control(
    request: ControlRequest<'_>,
) -> Result<Option<ControlHandle>, ControlOpenError> {
    let registration =
        super::registered(&request.loaded.destination_type).ok_or(ControlOpenError::Unsupported)?;
    // So that a report of this command names no run record beside the data when the records
    // are elsewhere.
    super::note_declared_place(
        &request.loaded.pipeline_id,
        &request.loaded.destination_type,
        &request.loaded.destination_bytes,
    );
    if super::control_place_missing(
        &request.loaded.destination_type,
        &request.loaded.destination_bytes,
        request.configured_bucket.as_deref(),
    ) {
        return Err(ControlOpenError::Invalid(super::CONTROL_PLACE_REQUIRED));
    }
    if registration.contract.supports_control_store() {
        // A type whose runs name a control bucket opens the place its `control` block names
        // instead. An object store opens its own, which holds the data, and routes the records.
        if registration
            .contract
            .configured_control_bucket_type()
            .is_some()
            && let Some(location) = super::declared_place(
                &request.loaded.destination_type,
                &request.loaded.destination_bytes,
            )
        {
            super::control_bucket_for(
                &request.loaded.destination_type,
                &request.loaded.destination_bytes,
                request.configured_bucket.clone(),
            )
            .map_err(ControlOpenError::Invalid)?;
            return open_declared(&location, request);
        }
        return registration.contract.open_control(request);
    }
    let location = declared_location(&request.loaded.destination_bytes)
        .ok_or(ControlOpenError::Unsupported)?;
    open_declared(&location, request)
}

/// Opens a declared location with the access asked for. Only [`ControlAccess::CreateOrWrite`]
/// creates a store that is not there.
pub(super) fn find_declared(
    location: &ControlLocation,
    secrets: &mut dyn SecretBackend,
    access: ControlAccess,
) -> Result<Option<DestinationStore>, &'static str> {
    Ok(match access {
        ControlAccess::ReadOnly => location.find(secrets, StoreAccess::ExistingOnly)?,
        // A directory opened as it is cannot be written, so a store that is there is opened
        // again as the run opens it.
        ControlAccess::ReadWrite => match location.find(secrets, StoreAccess::ExistingOnly)? {
            None => None,
            Some(_) => location.find(secrets, StoreAccess::Create)?,
        },
        ControlAccess::CreateOrWrite => location.find(secrets, StoreAccess::Create)?,
    })
}

fn open_declared(
    location: &ControlLocation,
    request: ControlRequest<'_>,
) -> Result<Option<ControlHandle>, ControlOpenError> {
    let store = find_declared(location, request.secrets, request.access)
        .map_err(ControlOpenError::of_code)?;
    Ok(store.map(|store| ControlHandle::new(store, location.describe())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unregistered_destination_type_has_no_control_store() {
        assert!(!supports_control_store("unregistered-control-test-type"));
    }
}
