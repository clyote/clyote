//! Destination selection and the destination-neutral contract port.
//!
//! The composition root registers every destination through [`register`]. The
//! core consults its contract, storage requirements, operation capabilities and
//! terminal-record reader without selecting a provider.
mod capabilities;
mod catalog;
mod control;
mod control_place;
mod external_control;
pub use catalog::{
    CatalogEntry, catalog_entry, catalog_ids, repair_dedup_declared, stability_declared,
};
pub use control_place::{
    CONTROL_CONFLICT, CONTROL_LOCATION_INVALID, CONTROL_NOT_TAKEN, CONTROL_PLACE_REQUIRED,
    DeclaredControl, ROWS_AND_POINTER_TOGETHER, control_block_problem, control_block_refusal,
    control_bucket_for, control_place_missing, declared_control, declared_control_for_store,
    declared_place, declared_record_location, note_declared_place, specify_control,
};
pub use external_control::{
    CONTROL_DATABASE_SCHEMA, CONTROL_FIELD, CONTROL_SECRET_FIELD, ControlLocation, ControlReceipt,
    ControlReceiptReader, ControlledDestination, MIN_CONTROLLED_DEADLINE_SECONDS, PublicationFacts,
    PublishFailure, PublishedStream, SharedHttp, control_block, controlled_deadline_problem,
    controlled_lease_policy, run_under_control,
};
mod objects;
mod reach;
pub use objects::destination_document;
mod stream_schemas;
pub use reach::{address_reason, destination_reason, folder_reason, system_words};
pub use stream_schemas::{
    STREAM_SCHEMAS_FIELD, StreamSchemas, empty_overwrite_line, note_empty_overwrite,
};
pub(crate) use stream_schemas::{is_stream, name_of, settings_keys, stream_entry};
mod service_root;
pub mod signals;
pub use service_root::{
    Identity, check_identity_host, check_identity_server, identity_may_go_to,
    identity_may_go_to_server, operator_address, valid_api_root,
};
mod runtime;
mod storage;
mod store;
mod table_format;
pub use capabilities::*;
pub use control::{
    ControlAccess, ControlHandle, ControlOpenError, has_control_store,
    keeps_control_on_this_machine, open_control, supports_control_store,
};
pub use objects::{
    OBJECT_DESTINATION_FIELDS, ObjectDestinationContract, ObjectDestinationPlan,
    object_compression, object_specification,
};
pub(crate) use objects::{effective_destination, parse_stream_override};
pub use runtime::*;
pub use storage::{
    ControlStorage, DataStorage, MAX_DIRECTORY_PATH_BYTES, StorageRequirements,
    valid_absolute_directory,
};
pub use store::{DestinationStore, StoreAccess, StorePorts, StoreRefusal, StoreRequest};
pub use table_format::{
    TableFormat, register_table_format, registered_table_formats, table_format,
};

use std::any::Any;
use std::path::Path;
use std::sync::{Arc, PoisonError, RwLock};

use serde_json::Value;

use crate::Diagnostic;
use crate::commit::{SourceSyncMode, TerminalRecordReader, WriteMode};
use crate::mapping::{MappingConfigError, OutputIdentity};

/// Behavior a registered destination declares instead of the core branching on
/// its type.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DestinationFlags {
    /// The destination merges deduplicated views itself, so the core never
    /// reads the previous view's objects before an `append_deduped` run.
    pub skip_previous_object_reads: bool,
    /// The destination's runs claim a run ID again after recovery ended its attempt for an
    /// expired lease (see `TerminalOutcome::ended_by_expiry`); others keep that outcome final.
    pub retries_expired_runs: bool,
    /// The destination can land raw files beside its data (a stream's `files` block). Without it
    /// the pipeline is refused with `files_unsupported_destination`.
    pub accepts_files: bool,
}

/// One selected pipeline stream, as offered to a destination contract during
/// offline validation.
pub struct StreamSelection {
    /// Position of the selection in the pipeline's `streams` list.
    pub index: usize,
    /// What the stream's per-stream settings are looked up by: its name, or its stream key
    /// `[namespace, name]` when another selected stream has the name too.
    pub name: Option<String>,
    pub sync_mode: Option<String>,
    /// The declared source stream's `primary_key`, parsed in the source
    /// namespace. `Ok(None)` when the stream is undeclared or has no key.
    pub primary_key: Result<Option<Vec<Vec<String>>>, MappingConfigError>,
    /// The declared source stream's cursor, parsed only in deduplicated
    /// modes, where it must be a typed destination column (see
    /// [`crate::dedup::SourceCursor::typing_diagnostic`]).
    pub cursor: Option<crate::dedup::SourceCursor>,
}

/// A validated destination configuration. The core keeps it opaque and hands it
/// back to the adapter that registered the destination.
pub trait LoadedDestination: Any + Send + Sync {
    /// Canonical output schema and format identity of every selected stream.
    fn output_identity(&self) -> OutputIdentity;
    /// The identity the table of one stream is written under, where the destination gives
    /// streams schemas of their own. `None` is [`Self::output_identity`].
    fn stream_output_identity(&self, _stream_key: &str) -> Option<OutputIdentity> {
        None
    }
    /// Destination write mode for a selected stream's source sync mode.
    ///
    /// # Errors
    /// Returns a safe diagnostic when the pair is unsupported.
    fn write_mode(&self, source_mode: SourceSyncMode) -> Result<WriteMode, Diagnostic>;
    /// Diagnostic reported when the plan rejects the output identity or the
    /// selected write modes.
    fn contract_mismatch(&self) -> Diagnostic;
    /// Object destinations return the shared mapper and writer configuration;
    /// adapter-managed destinations keep their configuration opaque.
    fn object_configuration(&self) -> Option<ObjectDestinationPlan> {
        None
    }
    fn as_any(&self) -> &dyn Any;
}

/// Whether a run keeps the records a source makes of its own (see
/// [`DestinationContract::source_records`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceRecords {
    /// In the control records of the run.
    Kept,
    /// Only in a control location, and the document declares none.
    NeedControl,
    /// Nowhere, whatever the document says.
    NotKept,
}

impl SourceRecords {
    /// For a destination that keeps nothing of a run but in the control location its document
    /// declares.
    #[must_use]
    pub fn in_control_location(destination: &Value) -> Self {
        if control_block(destination).is_some() {
            Self::Kept
        } else {
            Self::NeedControl
        }
    }
}

/// Offline configuration contract of a registered destination.
pub trait DestinationContract: Send + Sync {
    /// Provider-owned representation of an object reference in a run record.
    fn object_uri(&self, _namespace: &str, _path: &str) -> Option<String> {
        None
    }

    fn storage_requirements(&self) -> StorageRequirements {
        StorageRequirements::default()
    }

    /// Whether a commit keeps a record of the `protect` its rows were written under, so that a
    /// later run sees a change. A destination with a commit of its own keeps none.
    fn records_protection(&self) -> bool {
        true
    }

    /// Whether a run to the destination this document describes gives its source a place for
    /// records of its own, which a later attempt and a later run read: the files it read, the jobs
    /// it started. A source that needs them
    /// ([`crate::sources::SourceAdapter::needs_source_records`], or a stream read by a job) is
    /// refused unless they are kept.
    fn source_records(&self, _destination: &Value) -> SourceRecords {
        SourceRecords::Kept
    }

    /// Validate the persisted data-storage identity (`destination_bucket` keeps
    /// its historical field name). Adapter-managed data has no object namespace.
    fn valid_data_storage(&self, namespace: &str) -> bool {
        namespace.is_empty()
    }

    /// Whether a Pipeline with quality checks and no `commit_granularity` still commits once, at
    /// the end of the run, on a destination that commits windows by itself. The checks judge each
    /// commit, so a new default would change what `min_records` means.
    fn checks_keep_one_commit(&self) -> bool {
        false
    }

    /// Executable capabilities of this operation. Omission fails closed.
    fn capabilities(&self, _operation: DestinationOperation) -> Option<OperationCapabilities> {
        None
    }

    /// Rewriting committed objects is a separate maintenance contract. Omission
    /// fails closed even when this adapter supports native object extraction.
    fn repartition_capabilities(&self) -> Option<RepartitionCapabilities> {
        None
    }

    /// Clyote-owned configuration contract exposed by the destination `spec`
    /// operation. Adapters may omit it while the caller still supports their
    /// run path, but `destination describe` then shows no specification for that type.
    fn specification(&self) -> Option<Value> {
        None
    }

    /// The setting that names a database file on this machine, for an adapter that writes one:
    /// what `create pipeline` tells Git to ignore.
    fn database_file_setting(&self) -> Option<&'static str> {
        None
    }

    /// Every field the destination document may contain.
    fn allowed_fields(&self) -> &'static [&'static str];

    /// Write the settings a document may leave out because their default depends on the Pipeline,
    /// before [`Self::resolve_document`] and validation. `pipeline_id` is the ID of the Pipeline
    /// that names the destination and `document` the Pipeline file, `None` when only the settings
    /// a document must hold are checked. The default adds none.
    fn default_settings(
        &self,
        _pipeline_id: &str,
        _document: Option<&Path>,
        _destination: &mut Value,
    ) {
    }

    /// Fields [`Self::default_settings`] adds that no document writes: the loader accepts them
    /// beside [`Self::allowed_fields`], and no schema or specification names them.
    fn internal_fields(&self) -> &'static [&'static str] {
        &[]
    }

    /// Whether the files this destination lands lie beside its readable folders, under
    /// `data/<raw_path>/_files/` with each name spelled by [`crate::raw_names::folder_name`],
    /// instead of under `raw/<raw_path>/_files/`.
    fn files_in_data_folders(&self, _destination: &Value) -> bool {
        false
    }

    /// Resolve configuration that is relative to the destination document before validation.
    ///
    /// The default returns the document unchanged. An adapter whose configuration names a
    /// location on the local file system overrides it to bind a relative setting to the document
    /// directory, so the core never needs to know that adapter's fields.
    ///
    /// # Errors
    /// Returns a safe diagnostic when a relative setting cannot be resolved.
    fn resolve_document(
        &self,
        _document_path: &Path,
        _destination: &mut Value,
    ) -> Result<(), Vec<Diagnostic>> {
        Ok(())
    }

    /// Whether the loaded bytes of the destination document hold what
    /// [`Self::resolve_document`] made of it, for an adapter whose runtime reads them again
    /// without the Pipeline's folder. The digest of a Pipeline with blocks stays that of what
    /// was written.
    fn keeps_resolved_document(&self) -> bool {
        false
    }

    /// Validate the destination document against the selected streams. Called
    /// only after the pipeline itself was checked; diagnostics are appended in
    /// the returned order.
    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic>;
    /// Parse a destination document that already passed [`Self::validate`].
    ///
    /// # Errors
    /// Returns a safe diagnostic when the configuration cannot be represented.
    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic>;

    /// The secret this type cannot log in without although its configuration schema cannot mark
    /// it required, as another way to log in takes its place. `config` is the configuration given,
    /// and `given` says whether a secret of a name is. `None` (the default): no such secret.
    fn login_secret(
        &self,
        _config: &serde_json::Map<String, Value>,
        _given: &dyn Fn(&str) -> bool,
    ) -> Option<&'static str> {
        None
    }

    /// Whether this destination opens its commit control store through [`Self::open_control`].
    /// Checked offline by `serve` and the operator commands so no command keeps a type list.
    fn supports_control_store(&self) -> bool {
        false
    }

    /// Whether its data and control records are files on the disk of the machine that runs it, so a
    /// Pipeline read from a bucket cannot name it.
    fn keeps_control_on_this_machine(&self) -> bool {
        false
    }

    /// Whether a destination of this type may name, in a `control` block, another place for the
    /// control records its runs keep.
    fn takes_control_block(&self) -> bool {
        false
    }

    /// Whether a destination of this type also writes its committed tables as plain files in data
    /// folders, without being asked (see [`declares_data_folders`]).
    fn publishes_data_folders(&self) -> bool {
        false
    }

    /// Whether the field `path` of this type is where it keeps its records and its tables, and so
    /// not a place for the tables alone (see [`crate::raw_names::TABLES_PATH_FIELD`]).
    fn path_is_namespace(&self) -> bool {
        false
    }

    /// For a type whose runs keep their records in the bucket `CLYOTE_CONTROL_BUCKET` names, the
    /// destination type of that bucket's store.
    fn configured_control_bucket_type(&self) -> Option<&'static str> {
        None
    }

    /// What `validate` says of a `control` block on a type that refuses one for a reason worth
    /// saying. A type without a reason refuses it as any setting it does not declare.
    fn control_block_refusal(&self) -> Option<&'static str> {
        None
    }

    /// Open the commit control store this destination's run writes: the pointer, the lease and the
    /// run history. The operator commands (`status`, `state`, `history`, `serve`) call it through
    /// [`open_control`] and never name a type. `Ok(None)` means the store does not exist yet. The
    /// default refuses, so a type that registers no opener keeps the operator commands refused.
    ///
    /// # Errors
    /// [`ControlOpenError`] when the store cannot be opened.
    fn open_control(
        &self,
        _request: ControlRequest<'_>,
    ) -> Result<Option<ControlHandle>, ControlOpenError> {
        Err(ControlOpenError::Unsupported)
    }
}

/// Everything the composition root registers for one destination type.
pub struct DestinationRegistration {
    pub destination_type: &'static str,
    pub contract: Arc<dyn DestinationContract>,
    pub flags: DestinationFlags,
    /// Reader for terminal records this destination publishes outside
    /// `commits/` and `outcomes/`.
    pub terminal_records: Option<Arc<dyn TerminalRecordReader>>,
}

/// A destination type this build knows of but did not compile in, with the
/// safe message that names the Cargo feature providing it, and the prefix of
/// the terminal records it publishes, if any.
struct NotCompiled {
    destination_type: &'static str,
    terminal_record_prefix: Option<&'static str>,
    message: &'static str,
    storage_contract: Option<Arc<dyn DestinationContract>>,
    storage_flags: DestinationFlags,
}

struct Registry {
    entries: Vec<Arc<DestinationRegistration>>,
    not_compiled: Vec<NotCompiled>,
    unsupported_message: &'static str,
}

impl Registry {
    const fn empty() -> Self {
        Self {
            entries: Vec::new(),
            not_compiled: Vec::new(),
            unsupported_message: "No destination type is compiled into this build.",
        }
    }
}

#[cfg(not(test))]
static REGISTRY: RwLock<Registry> = RwLock::new(Registry::empty());
#[cfg(test)]
static REGISTRY: std::sync::LazyLock<RwLock<Registry>> = std::sync::LazyLock::new(tests::registry);

/// Why a destination registration was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegistrationError {
    EmptyType,
    /// The terminal-record prefix is not a safe segment or is used by the core.
    ReservedPrefix,
    /// Another registered destination already owns the terminal-record prefix.
    PrefixTaken,
    /// The type is registered, so this build compiles it in.
    Compiled,
    /// The type was declared not compiled into this build.
    NotCompiled,
}

/// Register a destination adapter. Registration is idempotent per destination
/// type: the first registration wins, and registering the type again returns
/// `Ok(false)` without changes.
///
/// # Errors
/// Rejects an empty type, a type declared not compiled (see
/// [`register_not_compiled`]), and a reserved or taken terminal-record prefix.
pub fn register(registration: DestinationRegistration) -> Result<bool, RegistrationError> {
    let kind = registration.destination_type;
    let prefix = registration
        .terminal_records
        .as_ref()
        .map(|reader| reader.record_prefix());
    if kind.is_empty() {
        return Err(RegistrationError::EmptyType);
    }
    let mut registry = REGISTRY.write().unwrap_or_else(PoisonError::into_inner);
    if registry
        .not_compiled
        .iter()
        .any(|entry| entry.destination_type == kind)
    {
        return Err(RegistrationError::NotCompiled);
    }
    if registry
        .entries
        .iter()
        .any(|entry| entry.destination_type == kind)
    {
        return Ok(false);
    }
    if let Some(prefix) = prefix {
        check_prefix(&registry, prefix)?;
    }
    registry.entries.push(Arc::new(registration));
    refresh_unsupported_message(&mut registry);
    Ok(true)
}

/// A terminal-record prefix must be a safe segment that neither the core nor
/// another destination (registered or declared not compiled) uses.
fn check_prefix(registry: &Registry, prefix: &str) -> Result<(), RegistrationError> {
    if !crate::commit::valid_segment(prefix)
        || crate::commit::BUILT_IN_TERMINAL_PREFIXES.contains(&prefix)
    {
        return Err(RegistrationError::ReservedPrefix);
    }
    let registered = registry.entries.iter().any(|entry| {
        entry
            .terminal_records
            .as_ref()
            .is_some_and(|reader| reader.record_prefix() == prefix)
    });
    let declared = registry
        .not_compiled
        .iter()
        .any(|entry| entry.terminal_record_prefix == Some(prefix));
    if registered || declared {
        return Err(RegistrationError::PrefixTaken);
    }
    Ok(())
}

/// Declare a destination type this build knows of but did not compile in,
/// with the Cargo `feature` that provides it and the prefix of the terminal
/// records it publishes, if any. Configuration that selects the type then
/// fails validation with [`crate::adapters::ADAPTER_NOT_COMPILED`] naming the
/// feature, and the unsupported-destination message stops listing it. Control
/// state of the type, or under its prefix, fails with
/// [`crate::commit::CommitError::AdapterNotCompiled`]. Idempotent per
/// destination type: the first declaration wins, and declaring a type again
/// returns `Ok(false)` without changes.
///
/// # Errors
/// Rejects an empty type, a type that is registered (so compiled in), and a
/// reserved or taken terminal-record prefix.
pub fn register_not_compiled(
    destination_type: &'static str,
    feature: &'static str,
    terminal_record_prefix: Option<&'static str>,
) -> Result<bool, RegistrationError> {
    register_not_compiled_inner(
        destination_type,
        crate::adapters::not_compiled_message(
            &format!("Destination type {destination_type}"),
            feature,
        ),
        terminal_record_prefix,
        None,
        DestinationFlags::default(),
    )
}

/// Declare a destination type this release does not provide in any build, with the prefix of the
/// terminal records it publishes, if any. Configuration that selects the type fails validation with
/// [`crate::adapters::ADAPTER_NOT_COMPILED`], and the message says the type is not available in this
/// release, so it names no Cargo feature to rebuild with. Idempotent per destination type, as
/// [`register_not_compiled`] is.
///
/// # Errors
/// Rejects an empty type, a type that is registered, and a reserved or taken terminal-record prefix.
pub fn register_unavailable(
    destination_type: &'static str,
    terminal_record_prefix: Option<&'static str>,
) -> Result<bool, RegistrationError> {
    register_not_compiled_inner(
        destination_type,
        crate::adapters::unavailable_message(&format!("Destination type {destination_type}")),
        terminal_record_prefix,
        None,
        DestinationFlags::default(),
    )
}

/// Declare an unavailable writer whose historical core object records remain
/// readable. The adapter still supplies its storage-identity validation; no
/// executable capabilities are exposed by this declaration.
///
/// # Errors
/// Returns the same registration conflicts as [`register_not_compiled`].
pub fn register_not_compiled_with_storage_contract(
    destination_type: &'static str,
    feature: &'static str,
    terminal_record_prefix: Option<&'static str>,
    contract: Arc<dyn DestinationContract>,
    flags: DestinationFlags,
) -> Result<bool, RegistrationError> {
    register_not_compiled_inner(
        destination_type,
        crate::adapters::not_compiled_message(
            &format!("Destination type {destination_type}"),
            feature,
        ),
        terminal_record_prefix,
        Some(contract),
        flags,
    )
}

fn register_not_compiled_inner(
    destination_type: &'static str,
    message: &'static str,
    terminal_record_prefix: Option<&'static str>,
    storage_contract: Option<Arc<dyn DestinationContract>>,
    storage_flags: DestinationFlags,
) -> Result<bool, RegistrationError> {
    if destination_type.is_empty() {
        return Err(RegistrationError::EmptyType);
    }
    let mut registry = REGISTRY.write().unwrap_or_else(PoisonError::into_inner);
    if registry
        .entries
        .iter()
        .any(|entry| entry.destination_type == destination_type)
    {
        return Err(RegistrationError::Compiled);
    }
    if registry
        .not_compiled
        .iter()
        .any(|entry| entry.destination_type == destination_type)
    {
        return Ok(false);
    }
    if let Some(prefix) = terminal_record_prefix {
        check_prefix(&registry, prefix)?;
    }
    registry.not_compiled.push(NotCompiled {
        destination_type,
        terminal_record_prefix,
        storage_contract,
        storage_flags,
        message,
    });
    refresh_unsupported_message(&mut registry);
    Ok(true)
}

/// Rebuild the supported-type message in stable order, independent of registration order.
fn refresh_unsupported_message(registry: &mut Registry) {
    let mut compiled = registry
        .entries
        .iter()
        .map(|entry| entry.destination_type)
        .collect::<Vec<_>>();
    compiled.sort_unstable();
    // Bounded: one message per newly registered or declared destination type.
    registry.unsupported_message = Box::leak(supported_types_message(&compiled).into_boxed_str());
}

fn supported_types_message(compiled: &[&str]) -> String {
    match compiled {
        [] => "No destination type is compiled into this build.".to_owned(),
        [only] => format!("Destination type must be {only}."),
        [first, last] => format!("Destination type must be {first} or {last}."),
        [rest @ .., last] => format!("Destination type must be {}, or {last}.", rest.join(", ")),
    }
}

/// The safe message for a destination type declared not compiled into this
/// build, naming the Cargo feature that provides it.
pub fn not_compiled(destination_type: &str) -> Option<&'static str> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .not_compiled
        .iter()
        .find(|entry| entry.destination_type == destination_type)
        .map(|entry| entry.message)
}

/// The safe message for a destination declared not compiled whose terminal
/// records use `prefix`.
pub(crate) fn not_compiled_prefix(prefix: &str) -> Option<&'static str> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .not_compiled
        .iter()
        .find(|entry| entry.terminal_record_prefix == Some(prefix))
        .map(|entry| entry.message)
}

/// [`DestinationContract::login_secret`] of the registered type `destination_type`.
pub fn login_secret(
    destination_type: &str,
    config: &serde_json::Map<String, Value>,
    given: &dyn Fn(&str) -> bool,
) -> Option<&'static str> {
    registered(destination_type)?
        .contract
        .login_secret(config, given)
}

/// The registration for a destination type, when one was registered.
pub fn registered(destination_type: &str) -> Option<Arc<DestinationRegistration>> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .entries
        .iter()
        .find(|entry| entry.destination_type == destination_type)
        .cloned()
}

/// The `path` of `destination`, a bucket that publishes data folders, with a leading `/`: a
/// folder of the bucket itself, where every other folder lies below `data/`.
#[must_use]
pub fn tables_path(destination: &Value) -> Option<String> {
    let found = destination
        .get("type")
        .and_then(Value::as_str)
        .and_then(registered)?;
    let contract = &found.contract;
    if !contract.publishes_data_folders() || contract.path_is_namespace() {
        return None;
    }
    destination
        .get(crate::raw_names::TABLES_PATH_FIELD)?
        .as_str()
        .filter(|path| crate::raw_names::valid_tables_path(path))
        .map(|path| format!("/{path}"))
}

/// Whether the committed tables of `destination` are written as plain files in data folders:
/// always for a type that publishes them ([`DestinationContract::publishes_data_folders`]),
/// whatever its `layout` says of the two values it may hold, except beside a table format, whose
/// table already makes the rows readable. `layout: flat_parts` asks for it on any document.
pub fn declares_data_folders(destination: &Value) -> bool {
    let text = |field: &str| destination.get(field).and_then(Value::as_str);
    match text("layout") {
        Some("flat_parts") => true,
        None | Some("staging") => {
            matches!(text("table"), None | Some("files"))
                && text("type")
                    .and_then(registered)
                    .is_some_and(|found| found.contract.publishes_data_folders())
        }
        Some(_) => false,
    }
}

/// Return the native-run configuration specification for a compiled destination.
pub fn specification(destination_type: &str) -> Option<Value> {
    specification_for_operation(destination_type, DestinationOperation::NativeRun)
}

/// Return a compiled destination's schema constrained to the requested operation.
pub fn specification_for_operation(
    destination_type: &str,
    operation: DestinationOperation,
) -> Option<Value> {
    let declared = capabilities(destination_type, operation)?;
    let entry = registered(destination_type)?;
    let spec = entry.contract.specification()?;
    let mut spec = declared.constrain_specification(spec);
    spec["operation_capabilities"] = capabilities::operation_specification(destination_type);
    spec["storage_requirements"] =
        serde_json::to_value(entry.contract.storage_requirements()).ok()?;
    Some(spec)
}

/// Format an object reference using the destination's persisted storage contract.
pub fn object_uri(kind: &str, namespace: &str, path: &str) -> Option<String> {
    storage_contract(kind)?.object_uri(namespace, path)
}

/// Storage required by a compiled destination.
pub fn storage_requirements(destination_type: &str) -> Option<StorageRequirements> {
    Some(
        registered(destination_type)?
            .contract
            .storage_requirements(),
    )
}

/// Whether a later run to a destination of this type sees that a stream's `protect` changed.
pub fn records_protection(destination_type: &str) -> bool {
    registered(destination_type).is_none_or(|entry| entry.contract.records_protection())
}

/// Where a run to this destination keeps the records a source makes of its own.
pub(crate) fn source_records(destination_type: &str, destination: &Value) -> SourceRecords {
    registered(destination_type).map_or(SourceRecords::Kept, |entry| {
        entry.contract.source_records(destination)
    })
}

/// Whether a destination of this type keeps its data as objects, and not as tables.
pub fn uses_object_storage(destination_type: &str) -> bool {
    storage_requirements(destination_type)
        .is_some_and(|requirements| requirements.data == DataStorage::Objects)
}

/// Validation retained for persisted records, including readable unavailable writers.
pub(crate) fn storage_contract(destination_type: &str) -> Option<Arc<dyn DestinationContract>> {
    if let Some(entry) = registered(destination_type) {
        return Some(entry.contract.clone());
    }
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .not_compiled
        .iter()
        .find(|entry| entry.destination_type == destination_type)
        .and_then(|entry| entry.storage_contract.clone())
}

/// Flags declared by a registered destination type.
pub(crate) fn flags(destination_type: &str) -> Option<DestinationFlags> {
    registered(destination_type)
        .map(|entry| entry.flags)
        .or_else(|| {
            REGISTRY
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .not_compiled
                .iter()
                .find(|entry| {
                    entry.destination_type == destination_type && entry.storage_contract.is_some()
                })
                .map(|entry| entry.storage_flags)
        })
}

/// Whether runs of `destination_type` run a run ID again after its attempt ended by an
/// expired lease, as declared by its registration.
pub(crate) fn retries_expired_runs(destination_type: &str) -> bool {
    flags(destination_type).is_some_and(|flags| flags.retries_expired_runs)
}

/// Whether a run's destination merges deduplicated views itself, so the core
/// must not read the previous view's objects.
pub(crate) fn skips_previous_reads(inputs: &crate::commit::ManifestInputs) -> bool {
    flags(&inputs.destination_type).is_some_and(|flags| flags.skip_previous_object_reads)
}

/// Every registered terminal-record reader, in registration order. The lock is
/// released before a caller invokes a reader.
pub(crate) fn terminal_record_readers() -> Vec<Arc<dyn TerminalRecordReader>> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .entries
        .iter()
        .filter_map(|entry| entry.terminal_records.clone())
        .collect()
}

/// Safe message naming every supported destination type.
pub(crate) fn unsupported_message() -> &'static str {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .unsupported_message
}

#[cfg(test)]
#[path = "../../tests/unit/destinations/tests.rs"]
mod tests;
