//! Which store keeps the control records of a Pipeline: one rule, for a run and for every command
//! that reads or writes what a run keeps.
//!
//! An object destination keeps them beside its data, and a warehouse whose runs name a control
//! bucket keeps them in that bucket. A `control` block names another place: a bucket of another
//! store, or a PostgreSQL server. Only the records move. Staged and published objects stay with
//! the data, and the generations the pointer names are those of the data store.
//!
//! A Pipeline whose records are still in the default place must not start from nothing in the
//! declared one. The object stores refuse that when they read the commit pointer
//! (`CLY-CONTROL-MOVED`); a warehouse refuses a block and a configured bucket that name two places
//! (`CLY-CONTROL-CONFLICT`).
use std::collections::BTreeMap;
use std::sync::{PoisonError, RwLock};
use std::time::Duration;

use serde_json::Value;

use crate::commit::{CasResult, CommitControlPort, CommitError, ListedObject, VersionedObject};
use crate::execution::{ExecutionError, SecretBackend, SecretValue};

use super::{
    CONTROL_FIELD, CONTROL_SECRET_FIELD, ControlAccess, ControlLocation, SecretSource, StoreAccess,
};

/// The code of a `control` block that cannot be used.
pub const CONTROL_LOCATION_INVALID: &str = "CLY-CONTROL-LOCATION-INVALID";
/// The code of a `control` block and a configured control bucket that name two places.
pub const CONTROL_CONFLICT: &str = "CLY-CONTROL-CONFLICT";
/// The code of a `control` block on a destination that commits its rows and its pointer together.
pub const CONTROL_NOT_TAKEN: &str = "CLY-CONTROL-DESTINATION-UNSUPPORTED";

/// The code of a destination that needs a place for its control records and is given none.
pub const CONTROL_PLACE_REQUIRED: &str = "CLY-CONTROL-PLACE-REQUIRED";

/// Why a destination that commits its rows and its pointer in one transaction takes no `control`
/// block.
pub const ROWS_AND_POINTER_TOGETHER: &str = "This destination commits its rows and the commit pointer in one transaction, so the pointer cannot be kept elsewhere: remove the control block.";

/// Adds the two settings to the `properties` of a destination specification whose type takes them.
pub fn specify_control(properties: &mut Value) {
    properties[CONTROL_FIELD] = serde_json::json!({
        "type": "object",
        "description": "Another place for the control records than the default one: a bucket of an object store, or a database server, named by `type`. Staged and published objects stay with the data."
    });
    properties[CONTROL_SECRET_FIELD] = serde_json::json!({
        "type": "string", "maxLength": 512, "secret": true,
        "description": "Secret reference for the control location, when its store needs a credential."
    });
}

/// The `control` block of a destination whose type keeps records of its own and takes one.
/// `None` for a document without the block, for one whose block does not read, and for every
/// other type.
#[must_use]
pub fn declared_place(destination_type: &str, destination: &[u8]) -> Option<ControlLocation> {
    super::registered(destination_type)
        .filter(|registration| registration.contract.takes_control_block())?;
    let document = super::destination_document(destination)?;
    ControlLocation::parse(&document).ok().flatten()
}

/// Whether a destination of `destination_type` keeps its control records in a place of its own and
/// is given none: no `control` block, and no value of `CLYOTE_CONTROL_BUCKET` (`configured`). A
/// value that is there but wrong is not a missing one.
#[must_use]
pub fn control_place_missing(
    destination_type: &str,
    destination: &[u8],
    configured: Option<&str>,
) -> bool {
    super::registered(destination_type).is_some_and(|registration| {
        registration
            .contract
            .configured_control_bucket_type()
            .is_some()
    }) && declared_place(destination_type, destination).is_none()
        && configured.is_none_or(str::is_empty)
}

/// What is wrong with the `control` block of a destination whose type takes one: the code, the
/// path in the destination document and a stable message. Offline: it opens nothing.
#[must_use]
pub fn control_block_problem(
    destination_type: &str,
    destination: &Value,
) -> Option<(&'static str, &'static str, &'static str)> {
    super::registered(destination_type)
        .filter(|registration| registration.contract.takes_control_block())?;
    let location = match ControlLocation::parse(destination) {
        Ok(Some(location)) => location,
        Ok(None) => return None,
        Err(path) => {
            return Some((
                CONTROL_LOCATION_INVALID,
                path,
                "The control block is not usable at this setting.",
            ));
        }
    };
    if let Err((path, message)) = location.check() {
        return Some((CONTROL_LOCATION_INVALID, path, message));
    }
    super::keeps_control_on_this_machine(location.destination_type()).then_some((
        CONTROL_LOCATION_INVALID,
        "/control/type",
        "A destination in the cloud cannot keep its control records on this machine's disk: name a bucket or PostgreSQL.",
    ))
}

/// The reason a destination type refuses a `control` block, when the document declares one and the
/// type has a reason of its own to give.
#[must_use]
pub fn control_block_refusal<'a>(
    destination_type: &str,
    settings: impl Iterator<Item = &'a String>,
) -> Option<&'static str> {
    let reason = super::registered(destination_type)?
        .contract
        .control_block_refusal()?;
    settings
        .into_iter()
        .any(|field| field == CONTROL_FIELD || field == CONTROL_SECRET_FIELD)
        .then_some(reason)
}

/// The control bucket a run of `destination_type` is given, from the value of
/// `CLYOTE_CONTROL_BUCKET` (`configured`): what the type's runtime reads from it, or, for a type
/// that keeps its records in a configured bucket and declares a `control` block, the name of the
/// place the block names. `Ok(None)` for a type that keeps them in its own bucket.
///
/// # Errors
/// [`CONTROL_CONFLICT`] when the block and the variable name two places, and the runtime's code
/// when the type needs a configured bucket and has none. A type with no runtime in this build
/// fails with `destination_adapter_unavailable`.
pub fn control_bucket_for(
    destination_type: &str,
    destination: &[u8],
    configured: Option<String>,
) -> Result<Option<String>, &'static str> {
    let runtime = super::runtime(destination_type).ok_or("destination_adapter_unavailable")?;
    let bucket_type = super::registered(destination_type)
        .and_then(|registration| registration.contract.configured_control_bucket_type());
    match (bucket_type, declared_place(destination_type, destination)) {
        (Some(bucket_type), Some(location)) => {
            let named = location.bucket_of(bucket_type);
            if configured
                .as_deref()
                .is_some_and(|bucket| !bucket.is_empty() && named != Some(bucket))
            {
                return Err(CONTROL_CONFLICT);
            }
            Ok(Some(location.deployment_scope(bucket_type)))
        }
        _ => runtime.control_bucket(configured),
    }
}

/// The control records of a destination in the place its `control` block names.
pub struct DeclaredControl {
    /// The records. A place that holds nothing yet, opened to read, answers every read with
    /// nothing.
    pub records: Box<dyn CommitControlPort>,
    /// Where they are, with no credential.
    pub location: String,
    /// The same, as the record beside the data keeps it ([`ControlLocation::place`]).
    pub place: Value,
    /// The destination prefix, under which the data objects lie.
    pub data_prefix: String,
}

/// Open the place the `control` block of a destination names, for the run or the command that
/// works on `pipeline_id`. `Ok(None)` when the document names none, so the records stay in the
/// default place of the type.
///
/// # Errors
/// The stable code of the failure to open the place or to read its secret.
pub fn declared_control(
    pipeline_id: &str,
    destination_type: &str,
    destination: &[u8],
    secrets: &mut dyn SecretBackend,
    access: ControlAccess,
) -> Result<Option<DeclaredControl>, &'static str> {
    let declared = open(destination_type, destination, secrets, access)?;
    note_record_location(
        pipeline_id,
        declared.as_ref().map(|declared| declared.location.as_str()),
    );
    Ok(declared)
}

/// [`declared_control`] for a tool that opens a store by its destination document alone, and
/// builds a secret backend only when one is needed. Nothing is created unless the tool may
/// create it.
///
/// # Errors
/// As [`declared_control`].
pub fn declared_control_for_store(
    destination_type: &str,
    destination: &[u8],
    secrets: SecretSource<'_>,
    access: StoreAccess,
) -> Result<Option<DeclaredControl>, &'static str> {
    let mut backend = LazyBackend {
        source: secrets,
        built: None,
    };
    let access = match access {
        StoreAccess::Create => ControlAccess::CreateOrWrite,
        StoreAccess::ExistingOnly => ControlAccess::ReadWrite,
        StoreAccess::ReadOnly => ControlAccess::ReadOnly,
    };
    open(destination_type, destination, &mut backend, access)
}

fn open(
    destination_type: &str,
    destination: &[u8],
    secrets: &mut dyn SecretBackend,
    access: ControlAccess,
) -> Result<Option<DeclaredControl>, &'static str> {
    let Some(location) = declared_place(destination_type, destination) else {
        return Ok(None);
    };
    let records: Box<dyn CommitControlPort> =
        match super::control::find_declared(&location, secrets, access)? {
            Some(store) => Box::new(store),
            None => Box::new(NoRecords),
        };
    let data_prefix = super::destination_document(destination)
        .and_then(|document| document.get("prefix")?.as_str().map(str::to_owned))
        .unwrap_or_default();
    Ok(Some(DeclaredControl {
        records,
        location: location.describe(),
        place: location.place(),
        data_prefix,
    }))
}

struct LazyBackend<'a> {
    source: SecretSource<'a>,
    built: Option<Box<dyn SecretBackend>>,
}

impl SecretBackend for LazyBackend<'_> {
    fn access(&mut self, resource: &str, timeout: Duration) -> Result<SecretValue, ExecutionError> {
        if self.built.is_none() {
            self.built = Some((self.source)().map_err(|_| ExecutionError::Secret)?);
        }
        self.built
            .as_mut()
            .ok_or(ExecutionError::Secret)?
            .access(resource, timeout)
    }
}

/// A declared place that does not exist yet and that the caller does not create: it holds nothing
/// and takes nothing.
struct NoRecords;

impl CommitControlPort for NoRecords {
    fn read(&mut self, _: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(None)
    }

    fn create_immutable(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, CommitError> {
        Err(CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        Err(CommitError::StoreFailure)
    }

    fn list_objects(
        &mut self,
        _: &str,
        _: usize,
        _: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        Ok(Vec::new())
    }
}

/// The declared place of each pipeline this process opened, so a report does not name a run record
/// beside the data when there is none there.
static RECORD_LOCATIONS: RwLock<BTreeMap<String, String>> = RwLock::new(BTreeMap::new());

fn note_record_location(pipeline_id: &str, location: Option<&str>) {
    let mut noted = RECORD_LOCATIONS
        .write()
        .unwrap_or_else(PoisonError::into_inner);
    match location {
        Some(location) => {
            noted.insert(pipeline_id.to_owned(), location.to_owned());
        }
        None => {
            noted.remove(pipeline_id);
        }
    }
}

/// Note the place the `control` block of a destination names for `pipeline_id`, without opening
/// it, for a process that opens its store by the destination document alone and then reports
/// where the run record is.
pub fn note_declared_place(pipeline_id: &str, destination_type: &str, destination: &[u8]) {
    let location = declared_place(destination_type, destination).map(|place| place.describe());
    note_record_location(pipeline_id, location.as_deref());
}

/// Where the records of `pipeline_id` are, when this process opened or noted a declared place
/// for it.
#[must_use]
pub fn declared_record_location(pipeline_id: &str) -> Option<String> {
    RECORD_LOCATIONS
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(pipeline_id)
        .cloned()
}
