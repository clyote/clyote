//! The control records another destination keeps in PostgreSQL through its `control` block: a
//! message topic or a spreadsheet, whose target holds no commit pointer.
//!
//! The records are rows of the control table of the named schema, under the same names an object
//! store gives them (`[<prefix>/]_clyote/control/...`), so they never meet the rows a `postgres`
//! destination keeps in that table for a Pipeline of the same id. The lease and the cursor follow
//! the one rule of every control store: a write names the generation it read, and a write whose
//! answer was lost is resolved by the commit protocol, which reads the row back.
//!
//! The connection has its own life. Nothing else runs on it, and it sits idle while the run reads
//! its source and writes its target, so it is checked before each call and opened again when the
//! server or the network closed it.
use super::PgControlStore;
use super::config::DestinationConfig;
use chrono::{DateTime, Utc};
use clyote_core::commit::hidden_area::{control_object_name, hidden_root, logical_control_path};
use clyote_core::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, ObjectRef, VersionedObject,
};
use clyote_core::destinations::{
    CONTROL_DATABASE_SCHEMA, DestinationStore, DynSecrets, StoreAccess, StoreRefusal, StoreRequest,
    destination_document,
};
use serde_json::{Value, json};
use std::time::Duration;

/// The settings a `control` block of type `postgres` takes. `secret` is the reference the
/// destination document holds in `control_secret`.
const CONTROL_SETTINGS: [&str; 10] = [
    "type",
    "host",
    "port",
    "database",
    "username",
    "target_schema",
    "ssl_mode",
    "connect_timeout_seconds",
    "statement_timeout_seconds",
    "secret",
];

/// A control statement is one row: it gets the time the protocol gives one call to a store, not
/// the time a data statement gets.
const CONTROL_STATEMENT_TIMEOUT_SECONDS: u64 = 30;

/// How long the check of an idle connection waits before the connection is opened again.
const CHECK_TIMEOUT: Duration = Duration::from_secs(5);

const SETTINGS_MESSAGE: &str = "The postgres control location takes host, port, database, username, target_schema, ssl_mode and the two timeouts.";
const SECRET_MESSAGE: &str = "The postgres control location takes its password in control_secret, as a secret reference, and never in the control block.";
const FIELD_MESSAGE: &str =
    "This setting of the postgres control location is missing or not usable.";
const TLS_MESSAGE: &str =
    "ssl_mode of a control location can be disable only for a server on this machine.";

/// The connection settings of a `control` block, checked without connecting.
pub(crate) fn settings(
    document: &Value,
) -> Result<DestinationConfig, (&'static str, &'static str)> {
    let object = document.as_object().ok_or(("/control", SETTINGS_MESSAGE))?;
    if object.contains_key("password") || object.contains_key("password_secret") {
        return Err(("/control", SECRET_MESSAGE));
    }
    if object
        .keys()
        .any(|key| !CONTROL_SETTINGS.contains(&key.as_str()))
    {
        return Err(("/control", SETTINGS_MESSAGE));
    }
    let mut full = object.clone();
    let secret = full
        .remove("secret")
        .ok_or(("/control_secret", SECRET_MESSAGE))?;
    full.insert("password_secret".to_owned(), secret);
    // Not the `public` of a destination: the records go where published configuration goes.
    full.entry("target_schema")
        .or_insert_with(|| json!(CONTROL_DATABASE_SCHEMA));
    full.entry("statement_timeout_seconds")
        .or_insert_with(|| json!(CONTROL_STATEMENT_TIMEOUT_SECONDS));
    full.insert("write_mode".to_owned(), json!("append"));
    full.insert("schema".to_owned(), json!({"type": "object"}));
    DestinationConfig::parse(&Value::Object(full)).map_err(|pointer| match pointer.as_str() {
        "/host" => ("/control/host", FIELD_MESSAGE),
        "/port" => ("/control/port", FIELD_MESSAGE),
        "/database" => ("/control/database", FIELD_MESSAGE),
        "/username" => ("/control/username", FIELD_MESSAGE),
        "/password_secret" => ("/control_secret", SECRET_MESSAGE),
        "/target_schema" => ("/control/target_schema", FIELD_MESSAGE),
        "/ssl_mode" => ("/control/ssl_mode", TLS_MESSAGE),
        "/connect_timeout_seconds" => ("/control/connect_timeout_seconds", FIELD_MESSAGE),
        "/statement_timeout_seconds" => ("/control/statement_timeout_seconds", FIELD_MESSAGE),
        _ => ("/control", SETTINGS_MESSAGE),
    })
}

/// Opens the store a `control` block names.
pub(crate) fn open(request: StoreRequest<'_>) -> Result<Option<DestinationStore>, StoreRefusal> {
    let invalid = StoreRefusal::Failed("destination_invalid");
    let document = destination_document(request.destination_bytes).ok_or(invalid)?;
    let config = settings(&document).map_err(|_| invalid)?;
    let mut backend = (request.secrets)().map_err(StoreRefusal::Failed)?;
    let secret = clyote_core::execution::resolve_destination_secret(
        &mut DynSecrets(&mut *backend),
        &config.password_secret,
        None,
        Duration::from_secs(10),
    )
    .map_err(|_| StoreRefusal::Failed("secret_unavailable"))?;
    let failed = |error| {
        StoreRefusal::Failed(match error {
            super::OpenError::Connect => "destination_connection_failed",
            super::OpenError::ControlTable => "destination_control_unavailable",
        })
    };
    let store = match request.access {
        StoreAccess::Create => {
            Some(PgControlStore::connect(&config, &secret.value).map_err(failed)?)
        }
        StoreAccess::ExistingOnly => {
            PgControlStore::open_existing(&config, &secret.value).map_err(failed)?
        }
    };
    Ok(store.map(|inner| {
        DestinationStore::control_only(BlockControlStore {
            inner,
            root: hidden_root(request.prefix),
        })
    }))
}

/// The row name of a path the commit protocol uses: a control path moves under the hidden root
/// of the location; any other path keeps its name.
fn row_name(root: &str, path: &str) -> String {
    control_object_name(root, path).into_owned()
}

struct BlockControlStore {
    inner: PgControlStore,
    /// `[<prefix>/]_clyote`.
    root: String,
}

impl BlockControlStore {
    /// The store, on a connection that answers.
    fn live(&mut self) -> &mut PgControlStore {
        self.inner.check_connection(CHECK_TIMEOUT);
        &mut self.inner
    }

    fn row_object(&self, object: &ObjectRef) -> ObjectRef {
        let mut object = object.clone();
        object.path = row_name(&self.root, &object.path);
        object
    }
}

// Every method of the port is here or is said why not. `holds_former_name_store` keeps its
// default, `false`: no release under the former name kept a control location in PostgreSQL, and the
// table a `postgres` destination kept then holds that destination's state, not this location's, so
// forwarding would refuse a Pipeline that only shares its ID with one. `verify_outputs` keeps its
// default too: it calls `verify_output` below for each object, which is where a name is mapped.
// `keeps_records_only` and `recorded_elsewhere` keep theirs: this store holds records and no data,
// so it keeps no record of where records are.
impl CommitControlPort for BlockControlStore {
    fn object_namespace(&self) -> Option<&str> {
        self.inner.object_namespace()
    }

    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Duration, CommitError> {
        self.inner.supervise_lease(now, timeout)
    }

    fn lease_remaining(&self, now: DateTime<Utc>) -> Option<Duration> {
        self.inner.lease_remaining(now)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.inner.output_verification_batch_size()
    }

    /// A location named by `control` holds records only, so the commands that clean may delete
    /// here: the replaced files in the bucket, and their entries and old run index rows in this
    /// table. A `postgres` destination keeps its answer, `false`: its table holds its state.
    fn collects_objects(&self) -> bool {
        true
    }

    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        let name = row_name(&self.root, path);
        self.live().read(&name, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        let name = row_name(&self.root, path);
        self.live().create_immutable(&name, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        let name = row_name(&self.root, path);
        self.live()
            .compare_and_swap(&name, expected_generation, bytes, timeout)
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        let name = row_name(&self.root, prefix);
        let mut listed = self.live().list_objects(&name, max_objects, timeout)?;
        // As an object store answers: a logical prefix gets logical paths back, and a caller that
        // named the rows themselves gets their names.
        if name != prefix {
            for object in &mut listed {
                if let Some(logical) = logical_control_path(&self.root, &object.path) {
                    object.path = logical.to_owned();
                }
            }
        }
        Ok(listed)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        let name = row_name(&self.root, path);
        self.live()
            .delete_object_generation(&name, generation, timeout)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        let object = self.row_object(object);
        self.live().verify_output(&object, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let object = self.row_object(object);
        self.live().read_output(&object, max_bytes, timeout)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/destination/block_control_tests.rs"]
mod tests;
