use std::collections::{BTreeMap, BTreeSet};
use std::sync::{PoisonError, RwLock};

use serde_json::Value;

use crate::Diagnostic;
use crate::mapping::value_forms::ValueForms;
use crate::secrets::SecretRef;

pub mod columns;
mod cursor_value;
pub use cursor_value::{CursorKind, CursorValue};
pub mod failure;
pub mod failure_class;
mod objects;
pub use objects::SourceObjectStore;
pub mod row_filter;
mod run_clock;
mod sample;
pub use sample::TableSample;
mod table_read;
pub use table_read::{
    READ_OVER_LIMIT_CODE, Step, TableAnswer, TableCursor, TableRead, TableStream,
    VALUE_OVER_LIMIT_CODE,
};
pub mod turns;
pub mod warnings;

/// An opaque source-type selector written in `source.type` and recorded with every run.
///
/// The core defines only [`Self::API`], the built-in declarative HTTP API source that reads a
/// manifest; every other source family owns its selector string and registers it through
/// [`register`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceType(&'static str);

impl SourceType {
    /// A declarative HTTP API described by a manifest. Built in, and the default.
    pub const API: Self = Self("api");

    /// Wrap a static selector string owned by a source adapter. Registration still checks selector
    /// syntax.
    #[must_use]
    pub const fn new(selector: &'static str) -> Self {
        Self(selector)
    }

    /// The value written in `source.type` and recorded with every run.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        self.0
    }

    /// Whether `text` is syntactically valid as a source-type selector.
    #[must_use]
    pub fn is_valid_selector(text: &str) -> bool {
        valid_adapter_id(text)
    }

    /// The selector `text` names among the built-in [`Self::API`] source and the adapters
    /// registered in this process, or `None` for any other text.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        if text == Self::API.as_str() {
            return Some(Self::API);
        }
        registered(text).map(|adapter| Self(adapter.source_type()))
    }
}

impl std::fmt::Display for SourceType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl AsRef<str> for SourceType {
    fn as_ref(&self) -> &str {
        self.0
    }
}

/// Shared source-runtime inputs supplied by the fenced run coordinator.
/// Adapter implementations emit records only through `sink`; candidate cursor
/// state is returned in `ExecutionOutcome` and is committed by the destination
/// path only after publication succeeds.
pub struct SourceRunContext<'a> {
    /// Per-pipeline source configuration validated during project loading.
    /// Keeping it in the run context lets a registered stateless adapter serve
    /// concurrent pipelines without storing credentials or settings globally.
    pub config: &'a serde_json::Map<String, Value>,
    /// Secret references keyed by pipeline config field.
    /// This contains reference identifiers only, never resolved secret values.
    pub secret_references: &'a BTreeMap<String, SecretRef>,
    pub selected_streams: Vec<SelectedStreamDescriptor>,
    /// Adapter-owned, bounded compiled source-document payload. It carries
    /// family-specific query metadata from offline loading into this run; it
    /// must not contain resolved credentials or unbounded source data.
    pub adapter_plan: Option<&'a Value>,
    pub committed_cursor_states: BTreeMap<usize, Value>,
    pub limits: &'a crate::execution::Limits,
    pub mode: crate::execution::Mode,
    pub allow_incremental: bool,
    pub pins: &'a BTreeMap<String, String>,
    pub http: &'a mut dyn crate::execution::HttpPort,
    pub secrets: &'a mut dyn crate::execution::SecretPort,
    pub clock: &'a mut dyn crate::execution::Clock,
    /// Every row the adapter hands over passes the stream's `protect` here.
    pub sink: crate::protect::SourceSink<'a>,
    pub lease_supervisor: Option<&'a mut dyn crate::execution::LeaseSupervisor>,
    pub cancellation: Option<&'a dyn crate::execution::CancellationPort>,
}

/// Scope for one adapter change capture read, including its initial snapshot when needed.
pub struct CdcRead {
    #[cfg(feature = "otel")]
    _span: crate::telemetry::Phase,
}

impl CdcRead {
    pub fn start() -> Self {
        Self {
            #[cfg(feature = "otel")]
            _span: crate::telemetry::Phase::start("clyote.cdc.read"),
        }
    }
}

impl SourceRunContext<'_> {
    /// Record one admitted change. The adapter supplies a position timestamp when available.
    pub fn observe_cdc(
        &self,
        operation: Option<&str>,
        position_time: impl FnOnce() -> Option<chrono::DateTime<chrono::Utc>>,
    ) {
        #[cfg(feature = "otel")]
        if let Some(operation) = operation {
            crate::telemetry::cdc_record(operation, || {
                position_time().map(|time| {
                    self.clock
                        .now()
                        .signed_duration_since(time)
                        .to_std()
                        .unwrap_or_default()
                })
            });
        }
        #[cfg(not(feature = "otel"))]
        let _ = (operation, position_time);
    }
}

/// A source-family-neutral description of one stream in an adapter-owned
/// source document. The source-family adapter parses its native document and
/// returns these descriptors; project loading then uses them for selection,
/// discovery, destination compatibility, and state identity without treating
/// the document as a manifest.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct SourceStreamDefinition {
    pub name: String,
    pub namespace: Option<String>,
    pub json_schema: Option<Value>,
    pub supported_sync_modes: Vec<crate::execution::SyncMode>,
    pub primary_key: Vec<Vec<String>>,
    pub cursor_field: Option<String>,
    pub cursor_kind: Option<SourceCursorKind>,
    /// Whether cursor state uses Clyote's partitioned checkpoint envelope.
    pub partitioned_cursor_state: bool,
}

/// Cursor value representation used by the common state-validation path.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceCursorKind {
    Datetime,
    Incrementing,
    /// An opaque token the family owns, committed as a `sync_token` state.
    SyncToken,
}

/// Destination-neutral description of one pipeline-selected source stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectedStreamDescriptor {
    pub source_index: usize,
    pub stream_key: String,
    pub source_mode: crate::commit::SourceSyncMode,
    pub primary_key_paths: Vec<Vec<String>>,
    pub cursor_field: Option<String>,
}

/// One source stream selected by the pipeline document.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct SelectedSourceStream {
    pub source_index: usize,
    pub sync_mode: crate::execution::SyncMode,
}

/// Parsed and validated source-document metadata supplied by a registered
/// source family. Stream ordering is stable and defines `source_index` in the
/// common execution and commit contracts.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct SourceDocumentPlan {
    pub streams: Vec<SourceStreamDefinition>,
    pub selected_streams: Vec<SelectedSourceStream>,
    /// Adapter-specific execution metadata produced while compiling the native
    /// source document. The common runtime transports it but never interprets it.
    pub adapter_plan: Value,
}

impl SourceDocumentPlan {
    /// Validate common invariants after family-specific parsing and before the
    /// loader exposes metadata to selection or destination validation.
    pub fn validate(&self) -> Result<(), Diagnostic> {
        const MAX_STREAMS: usize = 10_000;
        const MAX_ADAPTER_PLAN_BYTES: usize = 1024 * 1024;
        let adapter_plan_bytes = serde_json::to_vec(&self.adapter_plan).map_err(|_| {
            crate::diagnostic(
                "CLY-MANIFEST-PLAN-INVALID",
                "source",
                "/execution_plan",
                "Source type execution plan could not be encoded as JSON.",
            )
        })?;
        if adapter_plan_bytes.len() > MAX_ADAPTER_PLAN_BYTES {
            return Err(crate::diagnostic(
                "CLY-MANIFEST-PLAN-TOO-LARGE",
                "source",
                "/execution_plan",
                "Source type execution plan exceeds the 1 MiB limit.",
            ));
        }
        let dynamic_catalog = self
            .adapter_plan
            .get("dynamic_catalog")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if (!dynamic_catalog && self.streams.is_empty()) || self.streams.len() > MAX_STREAMS {
            return Err(crate::diagnostic(
                "CLY-MANIFEST-STREAMS-INVALID",
                "source",
                "/streams",
                "Manifest must define between 1 and 10000 streams.",
            ));
        }
        let mut keys = BTreeSet::new();
        let mut total_schema_bytes = 0usize;
        for (index, stream) in self.streams.iter().enumerate() {
            let path = format!("/streams/{index}");
            if stream.name.trim().is_empty()
                || stream.name.len() > 256
                || stream.name.chars().any(char::is_control)
                || stream.namespace.as_ref().is_some_and(|namespace| {
                    namespace.len() > 256 || namespace.chars().any(char::is_control)
                })
            {
                return Err(crate::diagnostic(
                    "CLY-MANIFEST-STREAM-INVALID",
                    "source",
                    &path,
                    "Source stream identity is invalid.",
                ));
            }
            let key = serde_json::to_string(&(stream.namespace.as_deref(), &stream.name))
                .expect("stream identity is serializable");
            if !keys.insert(key) {
                return Err(crate::diagnostic(
                    "CLY-MANIFEST-STREAM-DUPLICATE",
                    "source",
                    &path,
                    "Manifest contains a duplicate stream identity.",
                ));
            }
            if let Some(schema) = &stream.json_schema {
                if !schema.is_object() {
                    return Err(crate::diagnostic(
                        "CLY-MANIFEST-STREAM-SCHEMA-INVALID",
                        "source",
                        format!("{path}/json_schema"),
                        "Source stream schema must be a self-contained JSON Schema object.",
                    ));
                }
                let schema_bytes = serde_json::to_vec(schema).map_err(|_| {
                    crate::diagnostic(
                        "CLY-MANIFEST-STREAM-SCHEMA-INVALID",
                        "source",
                        format!("{path}/json_schema"),
                        "Source stream schema could not be encoded as JSON.",
                    )
                })?;
                total_schema_bytes = total_schema_bytes.saturating_add(schema_bytes.len());
                if schema_bytes.len() > 1024 * 1024 || total_schema_bytes > 16 * 1024 * 1024 {
                    return Err(crate::diagnostic(
                        "CLY-MANIFEST-STREAM-SCHEMA-TOO-LARGE",
                        "source",
                        format!("{path}/json_schema"),
                        "Source stream schemas exceed the family-neutral 16 MiB plan limit.",
                    ));
                }
                if jsonschema::validator_for(schema).is_err() {
                    return Err(crate::diagnostic(
                        "CLY-MANIFEST-STREAM-SCHEMA-INVALID",
                        "source",
                        format!("{path}/json_schema"),
                        "Source stream schema is invalid or contains unsupported references.",
                    ));
                }
            }
            if stream.supported_sync_modes.is_empty()
                || stream.supported_sync_modes.len() > 2
                || stream.supported_sync_modes.iter().any(|mode| {
                    stream
                        .supported_sync_modes
                        .iter()
                        .filter(|candidate| *candidate == mode)
                        .count()
                        > 1
                })
                || (stream.cursor_field.is_some() != stream.cursor_kind.is_some())
                || (stream.cursor_field.is_some()
                    != stream
                        .supported_sync_modes
                        .contains(&crate::execution::SyncMode::Incremental))
                || (stream.partitioned_cursor_state && stream.cursor_field.is_none())
                || stream.primary_key.iter().any(|path| {
                    path.is_empty()
                        || path.len() > 32
                        || path.iter().any(|field| {
                            field.is_empty()
                                || field.len() > 256
                                || field.chars().any(char::is_control)
                        })
                })
                || stream.cursor_field.as_ref().is_some_and(|field| {
                    field.is_empty() || field.len() > 256 || field.chars().any(char::is_control)
                })
            {
                return Err(crate::diagnostic(
                    "CLY-MANIFEST-STREAM-METADATA-INVALID",
                    "source",
                    &path,
                    "Source stream mode, cursor, or primary-key metadata is invalid.",
                ));
            }
        }
        let mut selected = BTreeSet::new();
        if !dynamic_catalog && self.selected_streams.is_empty() {
            return Err(crate::diagnostic(
                "CLY-MANIFEST-SELECTION-INVALID",
                "pipeline",
                "/streams",
                "Pipeline must select at least one supported source stream.",
            ));
        }
        for item in &self.selected_streams {
            let Some(stream) = self.streams.get(item.source_index) else {
                return Err(crate::diagnostic(
                    "CLY-MANIFEST-SELECTION-INVALID",
                    "pipeline",
                    "/streams",
                    "Pipeline selects a source stream that is not in the manifest.",
                ));
            };
            if !selected.insert(item.source_index)
                || !stream.supported_sync_modes.contains(&item.sync_mode)
            {
                return Err(crate::diagnostic(
                    "CLY-MANIFEST-SELECTION-INVALID",
                    "pipeline",
                    "/streams",
                    "Pipeline selects a duplicate stream or unsupported sync mode.",
                ));
            }
        }
        Ok(())
    }
}

/// What the rows of a source are, as `protect` holds them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordShape {
    /// Rows of a table. The source names the columns it reads before the first page of a
    /// protected stream, and a row holds no other.
    Table,
    /// Documents: a field may be absent from any record.
    Document,
}

/// A source family that produces bounded records and candidate state through
/// the ports shared by the run coordinator.
pub trait SourceAdapter: Send + Sync {
    /// Stable project-manifest adapter ID.
    fn source_type(&self) -> &'static str;

    /// What the rows are. No default: a table source also names its columns, see
    /// [`SourceSink::columns`](crate::protect::SourceSink::columns).
    fn record_shape(&self) -> RecordShape;

    /// The forms the columns of a selected stream take, for
    /// [`SourceSink::value_forms`](crate::protect::SourceSink::value_forms). It is asked of the
    /// plan a run is loaded into. By default no column takes a number.
    fn value_forms(&self, _stream_index: usize) -> ValueForms {
        ValueForms::default()
    }

    /// The share of the run's time after which a stream that can go on in the next run ends at
    /// its next safe point, asked of the plan a run is loaded into. By default all of it.
    fn soft_stop(&self) -> f64 {
        1.0
    }

    /// What this source takes in a stream's [`row_filter`] `where`. `None` (the default): the key
    /// is refused, because the source does not read a table of a database.
    fn where_rules(&self) -> Option<row_filter::WhereRules> {
        None
    }

    /// The `kind` of the manifest document this family reads. A Pipeline names a manifest by id,
    /// and the manifest's `kind` selects the adapter. It is the adapter ID unless a family names
    /// its document otherwise (the `view` type reads `kind: clyote-view`).
    fn document_kind(&self) -> &'static str {
        self.source_type()
    }

    /// Configuration schema exposed by native `spec`. Adapters that do not
    /// publish a static configuration schema fail this operation closed.
    fn specification(&self) -> Option<Value> {
        None
    }

    /// Bind what is relative to the Pipeline's `folder` in the `config` a run reads, such as the
    /// path of a database file. The default binds nothing.
    ///
    /// # Errors
    /// Returns a safe diagnostic when a relative setting cannot be bound.
    fn resolve_config(
        &self,
        _folder: &std::path::Path,
        _config: &mut serde_json::Map<String, Value>,
    ) -> Result<(), Diagnostic> {
        Ok(())
    }

    /// Parse the adapter's own source-document format into family-neutral
    /// stream metadata. The loader calls this only for a project that selected
    /// this registered adapter; the built-in manifest continues to use
    /// its existing compiler. Implementations must reject unknown or malformed
    /// source-document fields with a safe diagnostic.
    fn compile_source_document(
        &self,
        _source_document: &Value,
        _pipeline: &Value,
    ) -> Result<SourceDocumentPlan, Diagnostic> {
        Err(crate::diagnostic(
            "CLY-MANIFEST-LOADING-UNSUPPORTED",
            "source",
            "",
            "Registered source type does not support its own source-document format.",
        ))
    }

    /// A Pipeline with a placeholder for everything this family asks of one, so that
    /// [`check_document`] reads `source_document` alone as the load of a Pipeline reads it. A
    /// family whose document is checked with no value of a Pipeline keeps the default.
    fn stand_in_pipeline(&self, _source_document: &Value) -> Value {
        serde_json::json!({})
    }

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

    /// The key column of records that are committed rows of another output.
    /// Such a record already carries its control columns, so the sink writes it
    /// as it arrives instead of mapping it again: mapping would refuse those
    /// columns and replace the origin's row identity. A rewrite of that output
    /// can deliver a row again, so each stream of such a family must deduplicate
    /// on this column: its primary key is the column alone and its write mode is
    /// a deduplicating one. `None` (the default) means the records are mapped as
    /// usual, with no requirement.
    fn committed_record_key(&self) -> Option<&'static str> {
        None
    }

    /// Whether a run gives the rows of one key oldest first, as a table read by its cursor does.
    /// The row read last is then the current one: a deduplicating write ranks by the order of the
    /// read, and the cursor need not be a typed column of the destination. `false` by default.
    fn reads_oldest_first(&self) -> bool {
        false
    }

    /// Whether a run of this source keeps records of its own beside the cursor, as a folder read
    /// file by file does, so that it needs a destination with a place for them
    /// ([`crate::destinations::DestinationContract::keeps_source_records`]). `false` by default.
    fn needs_source_records(&self) -> bool {
        false
    }

    /// Whether a nested value of this source's records is one text, so that no path goes into
    /// it.
    fn nested_values_are_text(&self) -> bool {
        false
    }

    /// Whether this source's records give an object as one text, so that `record_as: flat` has
    /// no object to open. As [`Self::nested_values_are_text`] unless a source says otherwise.
    fn gives_objects_as_text(&self) -> bool {
        self.nested_values_are_text()
    }

    /// Execute the selected source streams. Implementations must honor the
    /// supplied limits, cancellation, and lease supervisor, and leave all
    /// durable state changes to the shared destination commit path. Resolve only
    /// declared `secrets`; validate the fully resolved configuration
    /// with [`validate_resolved_configuration`] before the first source request.
    fn execute(&self, context: SourceRunContext<'_>) -> Executed;
}

/// Shareable runtime handle used by adapter registries and composition roots.
pub type SharedSourceAdapter = std::sync::Arc<dyn SourceAdapter>;

/// Why source adapter registration was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegistrationError {
    EmptyId,
    InvalidId,
    BuiltInId,
    /// The adapter names an empty manifest document kind.
    EmptyDocumentKind,
    /// An adapter is already registered for this selector with a different manifest document
    /// kind, so the two registrations are not the same adapter.
    ConflictingRegistration,
    /// Another registered adapter already reads this manifest document kind.
    DocumentKindTaken,
}

static REGISTRY: RwLock<BTreeMap<&'static str, SharedSourceAdapter>> = RwLock::new(BTreeMap::new());

/// Register a family source adapter in the process composition root.
/// Registering the same selector with the same document kind again is idempotent and returns
/// `Ok(false)`: the first adapter wins. A second adapter that reuses a selector with a different
/// document kind, or that reads a document kind another selector already reads, is an error.
///
/// # Errors
/// Rejects empty, malformed, and built-in adapter IDs, an empty document kind, a selector
/// registered with a different document kind, and a document kind another selector owns.
pub fn register(adapter: SharedSourceAdapter) -> Result<bool, RegistrationError> {
    let id = adapter.source_type();
    if id.is_empty() {
        return Err(RegistrationError::EmptyId);
    }
    if !valid_adapter_id(id) {
        return Err(RegistrationError::InvalidId);
    }
    if id == SourceType::API.as_str() {
        return Err(RegistrationError::BuiltInId);
    }
    let kind = adapter.document_kind();
    if kind.is_empty() {
        return Err(RegistrationError::EmptyDocumentKind);
    }
    let mut registry = REGISTRY.write().unwrap_or_else(PoisonError::into_inner);
    if let Some(existing) = registry.get(id) {
        return if existing.document_kind() == kind {
            Ok(false)
        } else {
            Err(RegistrationError::ConflictingRegistration)
        };
    }
    if registry.values().any(|other| other.document_kind() == kind) {
        return Err(RegistrationError::DocumentKindTaken);
    }
    registry.insert(id, adapter);
    Ok(true)
}

/// Every source selector currently registered in this process, in sorted order (excluding the
/// built-in [`SourceType::API`] source).
#[must_use]
pub fn registered_types() -> Vec<SourceType> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .keys()
        .copied()
        .map(SourceType)
        .collect()
}

pub(crate) fn registered(source_type: &str) -> Option<SharedSourceAdapter> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(source_type)
        .cloned()
}

/// Whether the source gives an object as the text of it, which `record_as: flat` cannot open.
#[must_use]
pub fn gives_objects_as_text(source_type: &str) -> bool {
    registered(source_type).is_some_and(|adapter| adapter.gives_objects_as_text())
}

pub(crate) fn compile_source_document(
    source_type: &str,
    source_document: &Value,
    pipeline: &Value,
) -> Result<SourceDocumentPlan, Diagnostic> {
    let Some(adapter) = registered(source_type) else {
        return Err(crate::diagnostic(
            "CLY-SOURCE-TYPE-UNSUPPORTED",
            "source",
            "/type",
            "Selected source type is not registered in this build.",
        ));
    };
    let plan = adapter.compile_source_document(source_document, pipeline)?;
    plan.validate()?;
    Ok(plan)
}

/// What the manifest `document` of a registered family declares, checked without a Pipeline:
/// what the load of one refuses in the document is refused here, with no value, secret or
/// request. `None` when no registered family reads the `kind` of `document`.
pub fn check_document(document: &Value) -> Option<Result<SourceDocumentPlan, Diagnostic>> {
    let source_type = source_type_of_document_kind(document.get("kind")?.as_str()?)?;
    let adapter = registered(source_type)?;
    let mut document = document.clone();
    // The values a Pipeline gives are checked against the type's own schema, as at a load.
    if let Some(keys) = document.as_object_mut() {
        keys.remove("config_schema");
    }
    let pipeline = adapter.stand_in_pipeline(&document);
    Some(compile_source_document(source_type, &document, &pipeline))
}

/// The source type whose manifest documents declare `kind`, among the registered families.
pub(crate) fn source_type_of_document_kind(kind: &str) -> Option<&'static str> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .values()
        .find(|adapter| adapter.document_kind() == kind)
        .map(|adapter| adapter.source_type())
}

pub(crate) fn supports(source_type: &str) -> bool {
    source_type == SourceType::API.as_str() || registered(source_type).is_some()
}

/// [`SourceAdapter::login_secret`] of the registered type `source_type`.
pub fn login_secret(
    source_type: &str,
    config: &serde_json::Map<String, Value>,
    given: &dyn Fn(&str) -> bool,
) -> Option<&'static str> {
    registered(source_type)?.login_secret(config, given)
}

/// The committed-record key of a registered family, if it has one.
pub(crate) fn committed_record_key_of(source_type: &str) -> Option<&'static str> {
    registered(source_type)?.committed_record_key()
}

/// Whether a registered family reads the rows of one key oldest first. Of such a source the row
/// read last wins, and a deduplicated write ranks by no cursor column.
#[must_use]
pub fn reads_oldest_first(source_type: &str) -> bool {
    registered(source_type).is_some_and(|adapter| adapter.reads_oldest_first())
}

/// Whether a registered family keeps records of its own beside the cursor.
pub(crate) fn needs_source_records(source_type: &str) -> bool {
    registered(source_type).is_some_and(|adapter| adapter.needs_source_records())
}

pub(crate) fn specification(source_type: &str) -> Result<Value, Diagnostic> {
    let Some(adapter) = registered(source_type) else {
        return Err(crate::diagnostic(
            "CLY-SOURCE-TYPE-UNSUPPORTED",
            "source",
            "/type",
            "Selected source type is not registered in this build.",
        ));
    };
    let Some(specification) = adapter.specification() else {
        return Err(crate::diagnostic(
            "CLY-MANIFEST-CONFIG-SCHEMA-MISSING",
            "source",
            "/spec",
            "Registered source type does not expose a config schema.",
        ));
    };
    let Some(schema) = specification
        .get("connection_specification")
        .filter(|schema| schema.is_object())
    else {
        return Err(crate::diagnostic(
            "CLY-MANIFEST-CONFIG-SCHEMA-INVALID",
            "source",
            "/spec/connection_specification",
            "Registered source type config schema must be a JSON object schema.",
        ));
    };
    if specification.get("type").and_then(Value::as_str) != Some("Spec")
        || jsonschema::validator_for(schema).is_err()
    {
        return Err(crate::diagnostic(
            "CLY-MANIFEST-CONFIG-SCHEMA-INVALID",
            "source",
            "/spec/connection_specification",
            "Registered source type configuration schema is invalid.",
        ));
    }
    Ok(specification)
}

/// Validate the family configuration in `pipeline.config` against the
/// registered adapter's published specification. Diagnostics expose only
/// schema paths, never the rejected values.
pub fn validate_configuration(
    source_type: &str,
    config: &Value,
    secret_reference_keys: &BTreeSet<String>,
) -> Vec<Diagnostic> {
    let specification = match specification(source_type) {
        Ok(specification) => specification,
        Err(error) => return vec![error],
    };
    let schema = specification
        .get("connection_specification")
        .expect("registered specification was validated");
    let mut public_schema = schema.clone();
    let mut supplied = config.clone();
    for key in secret_reference_keys {
        if let Some(config) = supplied.as_object_mut() {
            config
                .entry(key)
                .or_insert_with(|| Value::String("secret-reference".into()));
        }
        if let Some(property) = public_schema
            .get_mut("properties")
            .and_then(Value::as_object_mut)
            .and_then(|properties| properties.get_mut(key))
        {
            *property = serde_json::json!({"type":"string"});
        }
    }
    validate_configuration_against_schema(&public_schema, &supplied)
}

/// Validate a complete source configuration after an adapter has resolved its
/// secret references. Adapters should call this before making source requests;
/// diagnostics contain schema paths but never rejected values.
pub fn validate_resolved_configuration(source_type: &str, config: &Value) -> Vec<Diagnostic> {
    let specification = match specification(source_type) {
        Ok(specification) => specification,
        Err(error) => return vec![error],
    };
    let schema = specification
        .get("connection_specification")
        .expect("registered specification was validated");
    validate_configuration_against_schema(schema, config)
}

fn validate_configuration_against_schema(schema: &Value, config: &Value) -> Vec<Diagnostic> {
    let validator = match jsonschema::validator_for(schema) {
        Ok(validator) => validator,
        Err(_) => {
            return vec![crate::diagnostic(
                "CLY-MANIFEST-CONFIG-SCHEMA-INVALID",
                "source",
                "/spec/connection_specification",
                "Registered source type configuration schema is invalid.",
            )];
        }
    };
    validator
        .iter_errors(config)
        .take(64)
        .map(|error| {
            crate::diagnostic(
                "CLY-SOURCE-CONFIG-INVALID",
                "pipeline",
                format!("/config{}", error.instance_path()),
                "Pipeline source configuration does not match the schema of the selected source type.",
            )
        })
        .collect()
}

/// What one source operation ends with.
type Executed = Result<crate::execution::ExecutionOutcome, crate::execution::ExecutionError>;

/// Dispatch one source operation through the selected registered adapter, or
/// through the built-in plan when its adapter ID is selected. The hash key of `protect` is read
/// here for a registered adapter, unless the caller already did; the built-in source reads it
/// with its other secrets.
pub fn execute_selected(
    built_in: &dyn SourceAdapter,
    selected_id: &str,
    mut context: SourceRunContext<'_>,
) -> Executed {
    for stream in &context.selected_streams {
        let forms = built_in.value_forms(stream.source_index);
        context.sink.set_value_forms(stream.source_index, forms);
    }
    context.sink.set_soft_stop(built_in.soft_stop());
    if selected_id == built_in.source_type() {
        context.sink.set_shape(built_in.record_shape());
        return noting_unseen(built_in, context);
    }
    let adapter = registered(selected_id).ok_or(crate::execution::ExecutionError::Configuration)?;
    context.sink.set_shape(adapter.record_shape());
    let SourceRunContext {
        config,
        secret_references,
        selected_streams,
        adapter_plan,
        committed_cursor_states,
        limits,
        mode,
        allow_incremental,
        pins,
        http,
        secrets,
        clock,
        sink,
        lease_supervisor,
        cancellation,
    } = context;
    let mut clock = run_clock::ReadClock::begin(clock);
    let mut context = SourceRunContext {
        config,
        secret_references,
        selected_streams,
        adapter_plan,
        committed_cursor_states,
        limits,
        mode,
        allow_incremental,
        pins,
        http,
        secrets,
        clock: &mut clock,
        sink: sink.reborrowed(),
        // Reborrowed for the shorter life of the clock, which the object bound must follow.
        lease_supervisor: lease_supervisor
            .map(|supervisor| -> &mut dyn crate::execution::LeaseSupervisor { supervisor }),
        cancellation,
    };
    // A discovery reads no row.
    let version = if matches!(context.mode, crate::execution::Mode::Discover) {
        None
    } else {
        context
            .sink
            .resolve_key(context.pins, &mut *context.secrets, context.limits.elapsed)?
    };
    let mut outcome = noting_unseen(adapter.as_ref(), context)?;
    if let Some(version) = version {
        outcome
            .secret_pins
            .insert(crate::protect::KEY_PIN.to_owned(), version);
    }
    Ok(outcome)
}

/// Run `adapter`, and note each protected field that none of its stream's records held: a
/// misspelled or renamed one is written as the source sends it. A table source names its columns
/// before its rows, so it cannot miss one this way.
fn noting_unseen(adapter: &dyn SourceAdapter, context: SourceRunContext<'_>) -> Executed {
    let protection = context.sink.protection().clone();
    let watched = adapter.record_shape() != RecordShape::Table
        && !matches!(context.mode, crate::execution::Mode::Discover);
    // What a run that failed left behind is not this run's.
    let _ = protection.take_unseen();
    let outcome = adapter.execute(context)?;
    if watched {
        for (stream, field) in protection.take_unseen() {
            crate::protect::note_unseen(stream, field);
        }
    }
    Ok(outcome)
}

pub(crate) fn valid_adapter_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
        && id.as_bytes()[0].is_ascii_lowercase()
}

#[cfg(test)]
#[path = "../../tests/unit/sources/tests.rs"]
mod tests;
