//! A control store the destination document declares, for a destination whose target cannot hold a
//! fenced cursor itself (a message topic, a spreadsheet).
//!
//! The rows of such a destination go to its target. The commit pointer, the run lease, the cursor
//! of every incremental stream and the receipt of every run go to a **control location**: the
//! store of another destination type that offers the commit control port with a conditional write
//! (an object store, a directory or a database table). The run is the shared commit protocol, so
//! the lease, the fence and the cursor advance are the ones the object destinations use.
//!
//! The target is written before the pointer moves. A pointer write that then fails leaves the
//! rows in the target and the cursor where it was, and the retry sends them again: the delivery
//! of such a destination is at-least-once, never fewer.
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::commit::{
    self, CommitControlPort, CommitError, CommitPointer, ExpiredRun, ExternalCommittedOutput,
    ExternalRecordFacts, ExternalRecordRules, ExternalRecovery, ExternalRunExtras,
    ExternalTableRef, LeasePolicy, ManifestInputs, ObjectRef, PriorRun, RunFailure, RunManifest,
    SourceSyncMode, TerminalRecordReader, TerminalRunStatus, TerminalStatus, WriteMode,
    external_run_manifest, validate_external_record,
};
use crate::execution::{
    CancellationPort, Clock, CommittedExecutionError, DestinationRecordSink, DestinationRunContext,
    DestinationRunControl, DestinationSecretPin, ExecutionError, HttpPort, HttpRequest,
    HttpResponse, HttpStreamResponse, HttpTransportOptions, SecretBackend, SecretValue,
};
use crate::mapping::OutputIdentity;

use super::{
    DestinationStore, DynCancellation, DynClock, DynSecrets, RunInvocation, StoreAccess,
    StoreRefusal, StoreRequest,
};

/// The destination document field that declares the control location.
pub const CONTROL_FIELD: &str = "control";
/// The destination document field that holds the secret reference the control location needs.
pub const CONTROL_SECRET_FIELD: &str = "control_secret";

/// The port of a `control` block in a database that names none.
const DATABASE_PORT: u64 = 5432;

/// The schema of a `control` block in a database that names none: the one published
/// configuration takes too. A database destination has a default of its own.
pub const CONTROL_DATABASE_SCHEMA: &str = crate::product::NAME;

/// The time one call to the control store may take.
const IO: Duration = Duration::from_secs(30);

/// The field of the control block that names the namespace of the store, by the field name the
/// destination type of the location uses for it: a bucket, a container, a directory or a database.
/// The runtime of the type says which of them it takes
/// ([`super::DestinationRuntime::check_control_location`]).
const NAMESPACE_FIELDS: [&str; 4] = ["bucket", "container", "path", "database"];

/// Where the control records of a destination are kept.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlLocation {
    destination_type: String,
    namespace: String,
    prefix: String,
    document: Value,
    secret: Option<String>,
}

fn valid_type_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

impl ControlLocation {
    /// Read the control location of a destination document: `Ok(None)` when it declares none.
    ///
    /// # Errors
    /// The path of the first field that is not usable, such as `/control/type`.
    pub fn parse(destination: &Value) -> Result<Option<Self>, &'static str> {
        let secret = match destination.get(CONTROL_SECRET_FIELD) {
            None => None,
            Some(value) => Some(
                value
                    .as_str()
                    .filter(|reference| {
                        reference.len() <= 512 && crate::secrets::reference_is_valid(reference)
                    })
                    .ok_or("/control_secret")?
                    .to_owned(),
            ),
        };
        let Some(control) = destination.get(CONTROL_FIELD) else {
            return if secret.is_some() {
                Err("/control_secret")
            } else {
                Ok(None)
            };
        };
        let object = control.as_object().ok_or("/control")?;
        let destination_type = object
            .get("type")
            .and_then(Value::as_str)
            .filter(|name| valid_type_name(name))
            .ok_or("/control/type")?
            .to_owned();
        let namespace = NAMESPACE_FIELDS
            .iter()
            .find_map(|field| object.get(*field))
            .and_then(Value::as_str)
            .filter(|namespace| !namespace.is_empty() && namespace.len() <= 1024)
            .ok_or("/control")?
            .to_owned();
        let prefix = match object.get("prefix") {
            None => String::new(),
            Some(value) => value
                .as_str()
                .filter(|prefix| prefix.len() <= 512 && !prefix.chars().any(char::is_control))
                .ok_or("/control/prefix")?
                .to_owned(),
        };
        if object.contains_key("secret") {
            return Err("/control/secret");
        }
        let mut document = object.clone();
        document.remove("prefix");
        if let Some(reference) = &secret {
            document.insert("secret".to_owned(), Value::String(reference.clone()));
        }
        Ok(Some(Self {
            destination_type,
            namespace,
            prefix,
            document: Value::Object(document),
            secret,
        }))
    }

    /// The destination type of the store that holds the control records.
    #[must_use]
    pub fn destination_type(&self) -> &str {
        &self.destination_type
    }

    /// The schema of a location in a database: `target_schema`, or the one a block that names
    /// none takes.
    #[must_use]
    pub fn database_schema(&self) -> &str {
        self.document
            .get("target_schema")
            .and_then(Value::as_str)
            .unwrap_or(CONTROL_DATABASE_SCHEMA)
    }

    /// The bucket the location names, when it is a bucket of the store `bucket_type` and has no
    /// prefix: the same place a configured control bucket of that name is.
    #[must_use]
    pub fn bucket_of(&self, bucket_type: &str) -> Option<&str> {
        (self.destination_type == bucket_type && self.prefix.trim_matches('/').is_empty())
            .then_some(self.namespace.as_str())
    }

    /// The name of this control deployment, where a destination names its tables after it: the
    /// bucket a configured control bucket would give, else a name derived from the place. It does
    /// not follow the address of a server, so a server that moves keeps the name.
    #[must_use]
    pub fn deployment_scope(&self, bucket_type: &str) -> String {
        if let Some(bucket) = self.bucket_of(bucket_type) {
            return bucket.to_owned();
        }
        let setting = |field: &str| {
            self.document
                .get(field)
                .and_then(Value::as_str)
                .unwrap_or_default()
        };
        let schema = match setting("target_schema") {
            "" if self.document.get("database").is_some() => CONTROL_DATABASE_SCHEMA,
            schema => schema,
        };
        let place = [
            self.destination_type.as_str(),
            &self.namespace,
            self.prefix.trim_matches('/'),
            schema,
            setting("account"),
        ]
        .join("\n");
        let digest = crate::digest::sha256_hex(place);
        format!(
            "{}-control-{}",
            crate::product::NAME,
            &digest[..32.min(digest.len())]
        )
    }

    /// Whether the location is usable: its destination type is in this build and keeps a control
    /// store, and its settings are those of that type. Offline: it opens nothing.
    ///
    /// # Errors
    /// The path in the destination document and a stable message.
    pub fn check(&self) -> Result<(), (&'static str, &'static str)> {
        self.check_address()?;
        let Some(runtime) =
            super::runtime(&self.destination_type).filter(|runtime| runtime.opens_store())
        else {
            return Err((
                "/control/type",
                super::not_compiled(&self.destination_type).unwrap_or(
                    "The control location names a destination type that this build does not provide or that keeps no control store.",
                ),
            ));
        };
        runtime.check_control_location(&self.document)
    }

    /// Refuse an `endpoint` that holds more than the address of a server, whether or not this
    /// build has the store: no client takes it, and a credential written there would stay in the
    /// document. The value is not repeated.
    ///
    /// # Errors
    /// The path in the destination document and a stable message.
    pub(crate) fn check_address(&self) -> Result<(), (&'static str, &'static str)> {
        match self.document.get("endpoint").and_then(Value::as_str) {
            Some(endpoint) if endpoint.contains(['@', '?', '#']) => Err((
                "/control/endpoint",
                "endpoint is the address of a server with no user, password, query or fragment.",
            )),
            _ => Ok(()),
        }
    }

    /// The reference of the secret the location needs, when it names one.
    #[must_use]
    pub fn secret_reference(&self) -> Option<&str> {
        self.secret.as_deref()
    }

    /// Where the records are, with no credential.
    #[must_use]
    pub fn describe(&self) -> String {
        format!(
            "{}:{}/{}",
            self.destination_type,
            self.namespace,
            self.prefix.trim_matches('/')
        )
    }

    /// What names the place, for the record kept beside a destination's data: the type, the
    /// bucket, container or database with its server and schema, the storage account and the
    /// prefix. No credential, no user name and no address of an object store. A value written
    /// out and the same value left to its default name one place, and so do two spellings of a
    /// server name in upper and lower case. A database always says its schema.
    #[must_use]
    pub fn place(&self) -> Value {
        let mut place = Map::new();
        place.insert("type".to_owned(), self.destination_type.clone().into());
        let setting = |field: &str| {
            self.document
                .get(field)
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
        };
        for (field, name) in [
            ("bucket", "bucket"),
            ("container", "container"),
            ("account", "account"),
            ("database", "database"),
        ] {
            if let Some(value) = setting(field) {
                place.insert(name.to_owned(), value.into());
            }
        }
        if let Some(host) = setting("host") {
            place.insert("host".to_owned(), host.to_ascii_lowercase().into());
        }
        if let Some(port) = self
            .document
            .get("port")
            .and_then(Value::as_u64)
            .filter(|port| *port != DATABASE_PORT)
        {
            place.insert("port".to_owned(), port.into());
        }
        if let Some(schema) = setting("target_schema")
            .or_else(|| setting("database").map(|_| CONTROL_DATABASE_SCHEMA))
        {
            place.insert("schema".to_owned(), schema.into());
        }
        let prefix = self.prefix.trim_matches('/');
        if !prefix.is_empty() {
            place.insert("prefix".to_owned(), prefix.into());
        }
        Value::Object(place)
    }

    /// Open the store of the location through the runtime registered for its type.
    ///
    /// # Errors
    /// The stable code of the failure: `destination_control_unavailable` when the type has no
    /// runtime that opens a store or the store is not there, `secret_unavailable` when the secret
    /// cannot be read, and the code the runtime reports otherwise.
    pub fn open(
        &self,
        secrets: &mut dyn SecretBackend,
        access: StoreAccess,
    ) -> Result<DestinationStore, &'static str> {
        self.find(secrets, access)?
            .ok_or("destination_control_unavailable")
    }

    /// As [`Self::open`], with `None` for a store that does not exist yet and that an access
    /// other than [`StoreAccess::Create`] does not create.
    ///
    /// # Errors
    /// As [`Self::open`].
    pub fn find(
        &self,
        secrets: &mut dyn SecretBackend,
        access: StoreAccess,
    ) -> Result<Option<DestinationStore>, &'static str> {
        let runtime = super::runtime(&self.destination_type)
            .filter(|runtime| runtime.opens_store())
            .ok_or("destination_control_unavailable")?;
        let mut resolved = BTreeMap::new();
        if let Some(reference) = &self.secret {
            let value = secrets
                .access(reference, IO)
                .map_err(|_| "secret_unavailable")?;
            resolved.insert(reference.clone(), value);
        }
        let bytes = serde_json::to_vec(&self.document).map_err(|_| "destination_invalid")?;
        let factory = move || -> Result<Box<dyn SecretBackend>, &'static str> {
            Ok(Box::new(ResolvedSecrets(resolved.clone())))
        };
        runtime
            .open_control_store(StoreRequest {
                destination_bytes: &bytes,
                bucket: &self.namespace,
                prefix: &self.prefix,
                access,
                secrets: &factory,
            })
            .map(|store| {
                store.map(|mut store| {
                    store.keeps_records_only();
                    store
                })
            })
            .map_err(|refusal| match refusal {
                StoreRefusal::Unsupported => "destination_control_unavailable",
                StoreRefusal::Failed(code) => code,
            })
    }
}

/// Serves the secrets that were read before the store was opened.
struct ResolvedSecrets(BTreeMap<String, SecretValue>);

impl SecretBackend for ResolvedSecrets {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        self.0.get(resource).cloned().ok_or(ExecutionError::Secret)
    }
}

/// One transport that two holders use one after the other: the source runner while it reads, the
/// publisher once the source has ended. A request never runs while another is open, because the
/// holders take turns.
pub struct SharedHttp<'a>(Rc<RefCell<&'a mut dyn HttpPort>>);

impl<'a> SharedHttp<'a> {
    /// Share `inner`.
    pub fn new(inner: &'a mut dyn HttpPort) -> Self {
        Self(Rc::new(RefCell::new(inner)))
    }

    /// Another holder of the same transport.
    #[must_use]
    pub fn handle(&self) -> Self {
        Self(Rc::clone(&self.0))
    }
}

impl HttpPort for SharedHttp<'_> {
    fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
        self.0.borrow().supports_transport_options(options)
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.0.borrow_mut().send(request, max_bytes, timeout)
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        self.0
            .borrow_mut()
            .send_streaming(request, max_bytes, timeout)
    }

    fn streams_bodies(&self) -> bool {
        self.0.borrow().streams_bodies()
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        self.0.borrow().fork_for_worker()
    }

    fn install_client_identity(&mut self, pem: &[u8]) -> Result<(), ExecutionError> {
        self.0.borrow_mut().install_client_identity(pem)
    }
}

/// Why the guard on the write phase stopped a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriteStop {
    /// The run was cancelled.
    Cancelled,
    /// The time the lease leaves for the write was spent.
    BudgetSpent,
}

/// The transport the adapter's write goes through. Before every request it checks the run's
/// cancellation and the time left of the write budget, and it cuts the request's own timeout to
/// that time, so a slow target cannot keep a write going past the lease: the request is not sent,
/// and the adapter's write ends with a failure the driver reads as the stop.
struct BoundedWrite<'a> {
    inner: &'a mut dyn HttpPort,
    clock: &'a dyn Clock,
    cancellation: &'a dyn CancellationPort,
    started: Duration,
    budget: Duration,
    stopped: &'a std::cell::Cell<Option<WriteStop>>,
}

impl BoundedWrite<'_> {
    /// The timeout the next request may use: the smaller of `timeout` and the budget left.
    fn admit(&self, timeout: Duration) -> Result<Duration, ExecutionError> {
        if self.cancellation.is_cancelled() {
            self.stopped.set(Some(WriteStop::Cancelled));
            return Err(ExecutionError::Cancelled);
        }
        match self
            .budget
            .checked_sub(self.clock.elapsed().saturating_sub(self.started))
            .filter(|left| !left.is_zero())
        {
            Some(left) => Ok(timeout.min(left)),
            None => {
                self.stopped.set(Some(WriteStop::BudgetSpent));
                Err(ExecutionError::Deadline)
            }
        }
    }
}

impl HttpPort for BoundedWrite<'_> {
    fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
        self.inner.supports_transport_options(options)
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let timeout = self.admit(timeout)?;
        self.inner.send(request, max_bytes, timeout)
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        let timeout = self.admit(timeout)?;
        self.inner.send_streaming(request, max_bytes, timeout)
    }

    fn streams_bodies(&self) -> bool {
        self.inner.streams_bodies()
    }

    fn install_client_identity(&mut self, pem: &[u8]) -> Result<(), ExecutionError> {
        self.inner.install_client_identity(pem)
    }
}

/// The record of one committed run, written to the control location with the pointer.
#[derive(Serialize, Deserialize)]
pub struct ControlReceipt {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_estimate: Option<crate::execution::MemoryMetrics>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_schema_observations: BTreeMap<String, crate::execution::SourceSchemaObservation>,
    pub schema_version: u32,
    pub pipeline_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub created_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub manifest_inputs: ManifestInputs,
    pub cursor_boundaries: BTreeMap<String, String>,
    pub resolved_secret_versions: BTreeMap<String, String>,
    pub outputs: Vec<ExternalCommittedOutput>,
    pub total_records: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub windows_remaining: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub partition_states_evicted: usize,
    /// The streams the run read to their end: see [`RunManifest::ended_streams`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ended_streams: Vec<String>,
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}

impl ControlReceipt {
    /// The path of the receipt under a record prefix.
    #[must_use]
    pub fn path(&self, record_prefix: &str) -> String {
        format!(
            "{record_prefix}/{}/{}/{}.json",
            self.pipeline_id, self.run_id, self.attempt_id
        )
    }

    fn facts(&self) -> ExternalRecordFacts<'_> {
        ExternalRecordFacts {
            schema_version: self.schema_version,
            pipeline_id: &self.pipeline_id,
            run_id: &self.run_id,
            attempt_id: &self.attempt_id,
            created_at: self.created_at,
            finished_at: self.finished_at,
            manifest_inputs: &self.manifest_inputs,
            cursor_boundaries: &self.cursor_boundaries,
            resolved_secret_versions: &self.resolved_secret_versions,
            outputs: &self.outputs,
            source_schema_observations: &self.source_schema_observations,
            total_records: self.total_records,
        }
    }
}

/// Reads the receipts of one destination type that keeps its control records in a declared
/// location. The receipt is written before the pointer that publishes it, so a receipt the pointer
/// does not reach was never published: recovery has nothing to complete.
pub struct ControlReceiptReader {
    /// The destination type that wrote the receipts.
    pub destination_type: &'static str,
    /// The first path segment of its receipts.
    pub record_prefix: &'static str,
    /// Whether the target of a published stream names a table of this destination.
    pub target_ok: fn(&ExternalTableRef) -> bool,
}

impl TerminalRecordReader for ControlReceiptReader {
    fn record_prefix(&self) -> &'static str {
        self.record_prefix
    }

    fn run_manifest(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        pipeline: &str,
        run: &str,
    ) -> Result<RunManifest, CommitError> {
        let record: ControlReceipt =
            serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidManifest)?;
        let facts = record.facts();
        validate_external_record(
            &facts,
            reference,
            pipeline,
            run,
            &ExternalRecordRules {
                destination_type: self.destination_type,
                record_prefix: self.record_prefix,
                require_nonzero_generation: true,
                require_empty_bucket: true,
                check_full_refresh_modes: true,
                target_ok: self.target_ok,
            },
        )?;
        Ok(external_run_manifest(
            &facts,
            ExternalRunExtras {
                memory_estimate: record.memory_estimate,
                destination_buffer_peak_bytes: None,
                windows_remaining: record.windows_remaining,
                partition_states_evicted: record.partition_states_evicted,
                ended_streams: record.ended_streams.clone(),
            },
        ))
    }

    fn run_status(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        pipeline: &str,
        run: &str,
    ) -> Result<TerminalRunStatus, CommitError> {
        Ok(self
            .run_manifest(reference, bytes, pipeline, run)?
            .external_terminal_status(self.destination_type))
    }

    fn recover_expired(
        &self,
        _: &mut dyn CommitControlPort,
        _: &str,
        _: &ExpiredRun<'_>,
        _: DateTime<Utc>,
        _: Duration,
    ) -> Result<ExternalRecovery, CommitError> {
        Ok(ExternalRecovery::NotApplicable)
    }
}

/// What the adapter reports for one stream it wrote to its target.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedStream {
    pub stream_key: String,
    pub target: ExternalTableRef,
    pub mode: WriteMode,
    pub source_mode: SourceSyncMode,
    pub records: u64,
}

/// Why the adapter's write to its target did not complete. The driver already refuses a request
/// of the write once the run is cancelled or the write budget is spent, so an adapter need not
/// check either; it may still return `Cancelled` when it notices a cancel itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishFailure {
    /// The run was cancelled before any row was written.
    Cancelled,
    /// An overwrite found no rows and was refused before anything was written.
    EmptyOverwrite,
    /// The target refused or did not confirm the write. Part of the rows may be in it.
    Rejected(&'static str),
}

/// What the driver needs to know about the destination.
pub struct ControlledDestination<'a> {
    /// The first path segment of the receipts it writes.
    pub record_prefix: &'static str,
    /// The identity of what a stream holds: the record schema and the layout.
    pub identity: OutputIdentity,
    /// The record schema, when the document declares one.
    pub schema: Option<&'a Value>,
    /// Secret versions to pin on the run.
    pub pins: Vec<DestinationSecretPin>,
    /// Where the write will append each stream, by stream key: the value the write then reports for
    /// it. A stream that replaces its target, or whose target is known only once the source is
    /// read, has no entry.
    pub append_targets: BTreeMap<String, ExternalTableRef>,
}

/// What the adapter sees when the source has ended and the rows are to be written.
pub struct PublicationFacts<'a> {
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub cursor_checkpoints: &'a BTreeMap<usize, commit::CursorCheckpoint>,
    /// How long the write to the target may take.
    pub budget: Duration,
}

/// The shortest `limits.deadline_seconds` of a run whose control records are at a declared location:
/// the run keeps the time of one control call for its receipt and its pointer.
pub const MIN_CONTROLLED_DEADLINE_SECONDS: u64 = IO.as_secs() + 1;

/// What a Pipeline is told whose deadline leaves such a run no time to read.
const SHORT_DEADLINE: &str = "With a control block, limits.deadline_seconds must be at least 31: a run keeps 30 seconds of it to write the receipt and move the pointer.";

/// The refusal of a deadline too short for a destination that runs under its declared control
/// location: the path in the Pipeline and the message. `None` for any other destination.
#[must_use]
pub fn controlled_deadline_problem(
    destination_type: &str,
    destination: &Value,
    deadline_seconds: u64,
) -> Option<(&'static str, &'static str)> {
    (deadline_seconds < MIN_CONTROLLED_DEADLINE_SECONDS
        && destination.get(CONTROL_FIELD).is_some()
        && !super::supports_control_store(destination_type))
    .then_some(("/limits/deadline_seconds", SHORT_DEADLINE))
}

/// The lease policy of a run under a declared control location. The lease outlives the run
/// deadline, because a write to the target takes effect as soon as it is sent and the pointer
/// cannot fence it afterwards.
///
/// # Errors
/// `InvalidLeasePolicy` when the deadline does not give a valid policy.
pub fn controlled_lease_policy(run_deadline_seconds: u64) -> Result<LeasePolicy, CommitError> {
    LeasePolicy::new(
        Duration::from_secs(run_deadline_seconds.saturating_add(60)),
        IO,
        Duration::from_secs(2),
        Duration::from_secs(run_deadline_seconds),
        IO,
    )
}

/// Refuses an append to another target than the one the stream's rows are in, before the source is
/// asked. The publication makes the same comparison, but only after the write, and a run it fails
/// moves no cursor: every later run would send the same rows again.
fn refuse_other_targets(
    pointer: &CommitPointer,
    pipeline_id: &str,
    append_targets: &BTreeMap<String, ExternalTableRef>,
) -> Result<(), CommitError> {
    let moved = append_targets.iter().find_map(|(stream, target)| {
        let previous = pointer.external_streams.get(stream)?;
        (previous.target != *target).then_some((stream, &previous.target, target))
    });
    let Some((stream, former, target)) = moved else {
        return Ok(());
    };
    let error = CommitError::AppendIdentityMismatch;
    let named = |target: &ExternalTableRef| {
        [&target.project, &target.dataset, &target.table]
            .into_iter()
            .filter(|part| !part.is_empty())
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("/")
    };
    let name = commit::stream_label(stream);
    crate::sources::failure::note_commit_failure("destination", "compare_target", &error);
    crate::sources::failure::note_refused_line(format!(
        "{}: stream {name} was appended to {} and the destination now names {}; put the former setting back, or run `{} reset state {pipeline_id}.{name}` to start the stream again in the new target",
        error.code(),
        named(former),
        named(target),
        crate::product::NAME,
    ));
    Err(error)
}

/// Run the selected streams of a pipeline under the shared commit protocol, with the control
/// records in `store` and the rows written by `write`.
///
/// `write` is called once per attempt, after the source has ended and while the run holds its
/// lease. It sends the rows the sink buffered, through the run's transport, and reports the
/// streams it wrote. The driver then
/// writes the receipt and moves the pointer, with the cursor of every incremental stream, in one
/// conditional write. A run whose pointer write fails leaves the rows in the target.
///
/// # Errors
/// The run failure of the stage that failed.
pub fn run_under_control<S, Sink, Write>(
    store: &mut S,
    invocation: RunInvocation<'_>,
    destination: ControlledDestination<'_>,
    sink: Sink,
    write: Write,
) -> super::RunResult
where
    S: CommitControlPort,
    Sink: DestinationRecordSink,
    Write: FnOnce(
        Sink::Input,
        &PublicationFacts<'_>,
        &mut dyn HttpPort,
    ) -> Result<Vec<PublishedStream>, PublishFailure>,
{
    let RunInvocation {
        loaded,
        run_id,
        attempt_id,
        owner,
        limits,
        deadline_seconds,
        http,
        secrets,
        clock,
        cancellation,
        ..
    } = invocation;
    let lease = controlled_lease_policy(deadline_seconds)?;
    let expired = lease.expired_before(clock.now());
    let mut history = commit::HistoryReadContext::new(IO, Some(cancellation));
    match commit::prior_terminal_with_history(
        store,
        &loaded.pipeline_id,
        run_id,
        expired,
        &mut history,
    )? {
        Some(PriorRun::Terminal(manifest)) if !commit::ended_by_expiry(&manifest) => {
            return Ok((*manifest, true));
        }
        Some(PriorRun::Terminal(_)) | None => {}
        Some(PriorRun::Active) => return Err(RunFailure::Execution("pipeline_active")),
    }
    commit::recover_before_run_with_history(store, &loaded.pipeline_id, expired, &mut history)?;
    if let Some(pointer) = commit::read_pointer_snapshot(store, &loaded.pipeline_id, IO)? {
        refuse_other_targets(&pointer, &loaded.pipeline_id, &destination.append_targets)?;
    }
    if let Some(schema) = destination.schema {
        commit::record_external_output_schema(
            store,
            &loaded.pipeline_id,
            &destination.identity,
            schema,
            IO,
        )?;
    }
    commit::record_output_contract_version(
        store,
        &loaded.pipeline_id,
        crate::output_contract::CONTRACT_VERSION,
        IO,
    )?;
    let ControlledDestination {
        record_prefix,
        identity,
        pins,
        ..
    } = destination;
    let shared = SharedHttp::new(http);
    let mut source_http = shared.handle();
    let mut publish_http = shared.handle();
    let mut secrets = DynSecrets(secrets);
    let mut write = Some(write);
    let rejected = std::cell::Cell::new(None);
    let result = loaded
        .plan
        .execute_or_resume_selected_streams_with_destination_pins(
            store,
            &loaded.pipeline_id,
            run_id.into(),
            attempt_id.into(),
            owner,
            lease,
            &DynCancellation(cancellation),
            &mut source_http,
            &mut secrets,
            &mut DynClock(clock),
            sink,
            &loaded.remaining_execution_limits(limits),
            &loaded.resolver_secret_pins,
            None,
            &pins,
            |control, context, cancellation| {
                let timeout = control
                    .supervise_lease(context.source_completed_at, context.publisher_budget)
                    .map_err(CommittedExecutionError::Commit)?;
                let now = context.source_completed_at;
                let generation = control.generation();
                let write = write
                    .take()
                    .ok_or(CommittedExecutionError::Commit(CommitError::StoreFailure))?;
                let result = publish(
                    control,
                    context,
                    cancellation,
                    timeout,
                    generation,
                    &identity,
                    record_prefix,
                    &rejected,
                    &mut publish_http,
                    write,
                );
                match &result {
                    Err(CommittedExecutionError::Commit(
                        CommitError::InvalidPreparedOutput
                        | CommitError::AppendIdentityMismatch
                        | CommitError::InvalidManifest
                        | CommitError::LeaseExpired,
                    )) => {
                        let _ = control.finish_failed(now, TerminalStatus::Failed, "commit_failed");
                    }
                    Err(CommittedExecutionError::Execution(ExecutionError::Cancelled)) => {
                        let _ = control.finish_failed(now, TerminalStatus::Cancelled, "cancelled");
                    }
                    Err(CommittedExecutionError::Execution(
                        ExecutionError::EmptyOverwriteRejected,
                    )) => {
                        let _ = control.finish_failed(
                            now,
                            TerminalStatus::Failed,
                            "empty_overwrite_rejected",
                        );
                    }
                    Err(CommittedExecutionError::Execution(_)) => {
                        let _ = control.finish_failed(now, TerminalStatus::Failed, "commit_failed");
                    }
                    _ => {}
                }
                result
            },
        );
    match result {
        Ok(()) => Ok((
            commit::materialize_run_manifest(store, &loaded.pipeline_id, run_id, IO)?,
            false,
        )),
        Err(CommittedExecutionError::Commit(
            error @ (CommitError::OutcomeUnknown | CommitError::StoreFailure),
        )) => {
            // The receipt says whether the pointer moved. A pointer write whose answer was lost
            // is read back inside the publication, and a receipt that is absent now does not
            // say it will stay absent: the run is left as it is, and the next run recovers it.
            if let Some(PriorRun::Terminal(manifest)) =
                commit::prior_terminal_snapshot(store, &loaded.pipeline_id, run_id)?
                && manifest.attempt_id == attempt_id
                && manifest.status == TerminalStatus::Succeeded
            {
                return Ok((*manifest, false));
            }
            Err(error.into())
        }
        Err(CommittedExecutionError::Commit(error)) => Err(error.into()),
        Err(error) => match rejected.get() {
            Some(code) => Err(RunFailure::Execution(code)),
            None => Err(RunFailure::Execution(commit::safe_execution_error(&error))),
        },
    }
}

#[allow(clippy::too_many_arguments)]
fn publish<S, Input>(
    store: &mut DestinationRunControl<'_, S>,
    context: DestinationRunContext<'_, Input>,
    cancellation: &dyn CancellationPort,
    timeout: Duration,
    generation: u64,
    identity: &OutputIdentity,
    record_prefix: &'static str,
    rejected: &std::cell::Cell<Option<&'static str>>,
    http: &mut dyn HttpPort,
    write: impl FnOnce(
        Input,
        &PublicationFacts<'_>,
        &mut dyn HttpPort,
    ) -> Result<Vec<PublishedStream>, PublishFailure>,
) -> Result<(), CommittedExecutionError>
where
    S: CommitControlPort,
{
    use CommittedExecutionError::{Commit, Execution};
    let started = context.clock.elapsed();
    let remaining = |clock: &dyn Clock| {
        timeout
            .checked_sub(clock.elapsed().saturating_sub(started))
            .filter(|time| !time.is_zero())
            .ok_or(CommitError::LeaseExpired)
    };
    let path = commit::pointer_path(&context.pipeline_id);
    let current = store
        .read(&path, remaining(context.clock).map_err(Commit)?)
        .map_err(Commit)?
        .ok_or(Commit(CommitError::InvalidPointer))?;
    commit::check_pointer_object(&current).map_err(Commit)?;
    if current.generation != generation {
        return Err(Commit(CommitError::FencedOwner));
    }
    let pointer: CommitPointer =
        serde_json::from_slice(&current.bytes).map_err(|_| Commit(CommitError::InvalidPointer))?;
    let active = pointer
        .active_run
        .as_ref()
        .filter(|active| {
            active.run_id == context.run_id
                && active.attempt_id == context.attempt_id
                && active.owner == context.owner
                && active.fence == context.fence
        })
        .cloned()
        .ok_or(Commit(CommitError::FencedOwner))?;
    if cancellation.is_cancelled() {
        return Err(Execution(ExecutionError::Cancelled));
    }
    let DestinationRunContext {
        pipeline_id,
        run_id,
        attempt_id,
        owner,
        fence,
        cursor_checkpoints,
        selected_streams,
        clock,
        destination_input,
        outcome,
        ..
    } = context;
    let facts = PublicationFacts {
        run_id: &run_id,
        attempt_id: &attempt_id,
        cursor_checkpoints: &cursor_checkpoints,
        budget: remaining(clock).map_err(Commit)?,
    };
    let stopped = std::cell::Cell::new(None);
    let mut bounded = BoundedWrite {
        inner: http,
        clock,
        cancellation,
        started: clock.elapsed(),
        budget: facts.budget,
        stopped: &stopped,
    };
    let published = write(destination_input, &facts, &mut bounded).map_err(|failure| {
        match (failure, stopped.get()) {
            (PublishFailure::EmptyOverwrite, _) => {
                Execution(ExecutionError::EmptyOverwriteRejected)
            }
            // A request the guard refused ended the write: a cancel is a cancel, and the spent
            // budget is a failed write, whatever the adapter made of the refusal.
            (_, Some(WriteStop::Cancelled)) | (PublishFailure::Cancelled, _) => {
                Execution(ExecutionError::Cancelled)
            }
            (_, Some(WriteStop::BudgetSpent)) => {
                rejected.set(Some("destination_write_failed"));
                Execution(ExecutionError::Http)
            }
            (PublishFailure::Rejected(code), None) => {
                rejected.set(Some(code));
                Execution(ExecutionError::Http)
            }
        }
    })?;
    let mut outputs = Vec::new();
    let mut checkpoints = BTreeMap::new();
    let mut published_sources = Vec::new();
    for stream in &published {
        let key = &stream.stream_key;
        let mut evolution = None;
        let target = stream.target.clone();
        if stream.mode == WriteMode::Append {
            // An append continues a view only under the identity the view was written with.
            if let Some(previous) = pointer.external_streams.get(key) {
                if previous.target != target {
                    return Err(Commit(CommitError::AppendIdentityMismatch));
                }
                if previous.identity != *identity {
                    evolution = Some(
                        commit::external_evolution_proof(
                            store,
                            &pipeline_id,
                            &previous.identity,
                            identity,
                            remaining(clock).map_err(Commit)?,
                        )
                        .map_err(Commit)?
                        .ok_or(Commit(CommitError::AppendIdentityMismatch))?,
                    );
                }
            }
            if pointer
                .streams
                .get(key)
                .is_some_and(|previous| previous.identity != *identity)
            {
                return Err(Commit(CommitError::AppendIdentityMismatch));
            }
        }
        let selected = selected_streams
            .iter()
            .find(|selected| selected.stream_key == *key);
        if let Some(checkpoint) =
            selected.and_then(|selected| cursor_checkpoints.get(&selected.source_index))
        {
            checkpoints.insert(key.clone(), checkpoint.clone());
        }
        published_sources.extend(selected.map(|selected| selected.source_index));
        outputs.push(ExternalCommittedOutput {
            stream: key.clone(),
            identity: identity.clone(),
            target,
            mode: stream.mode,
            source_mode: stream.source_mode,
            records: stream.records,
            evolution,
        });
    }
    let (windows_remaining, partition_states_evicted) =
        receipt_observations(&outcome.report, &published_sources);
    let finished_at = clock.now();
    if finished_at >= active.lease_deadline {
        return Err(Commit(CommitError::LeaseExpired));
    }
    let receipt = ControlReceipt {
        memory_estimate: Some(outcome.report.memory),
        source_schema_observations: BTreeMap::new(),
        schema_version: commit::POINTER_SCHEMA_VERSION,
        pipeline_id: pipeline_id.clone(),
        run_id: run_id.clone(),
        attempt_id: attempt_id.clone(),
        created_at: active
            .created_at
            .ok_or(Commit(CommitError::InvalidPreparedOutput))?,
        finished_at,
        manifest_inputs: active.manifest_inputs.clone(),
        cursor_boundaries: active.cursor_boundaries.clone(),
        resolved_secret_versions: active.resolved_secret_versions.clone(),
        total_records: outputs.iter().map(|output| output.records).sum(),
        outputs,
        windows_remaining,
        partition_states_evicted,
        ended_streams: outcome.report.ended_streams(&selected_streams),
    };
    let bytes = serde_json::to_vec(&receipt).map_err(|_| Commit(CommitError::InvalidManifest))?;
    let reference = ObjectRef {
        path: receipt.path(record_prefix),
        bytes: bytes.len() as u64,
        sha256: crate::digest::sha256_hex(&bytes),
        records: receipt.total_records,
        generation: store
            .create_immutable(
                &receipt.path(record_prefix),
                bytes,
                remaining(clock).map_err(Commit)?,
            )
            .map_err(Commit)?,
    };
    if commit::compare_and_swap_external_publication(
        store,
        &path,
        pointer,
        generation,
        &run_id,
        &attempt_id,
        &owner,
        fence,
        &receipt.outputs,
        &checkpoints,
        &reference,
        remaining(clock).map_err(Commit)?,
    )
    .map_err(Commit)?
    .is_none()
    {
        return Err(Commit(CommitError::ConcurrentModification));
    }
    Ok(())
}

/// What the run's own report adds to its receipt, as the standard path records it: whether the
/// source stopped with windows left for the next run, and how many partition states it dropped
/// from the streams this run published (`sources` are their source indexes).
fn receipt_observations(
    report: &crate::execution::ExecutionReport,
    sources: &[usize],
) -> (bool, usize) {
    let evicted = sources
        .iter()
        .filter_map(|source| report.partition_states_evicted_by_stream.get(source))
        .fold(0_usize, |total, count| total.saturating_add(*count));
    (report.windows_remaining, evicted)
}

/// The value of the `control` block in a JSON document, for the adapters' own checks.
#[must_use]
pub fn control_block(destination: &Value) -> Option<&Map<String, Value>> {
    destination.get(CONTROL_FIELD)?.as_object()
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;
    use crate::execution::ExecutionReport;

    #[test]
    fn a_recorded_place_holds_no_user_name_and_no_secret() {
        // Built directly: `parse` checks a reference against the syntaxes of the whole process.
        let location = ControlLocation {
            destination_type: "records_db".to_owned(),
            namespace: "state".to_owned(),
            prefix: "/team/".to_owned(),
            document: serde_json::json!({
                "type": "records_db", "host": "db.example.com", "port": 6000,
                "database": "state", "username": "writer", "target_schema": "ledger",
                "ssl_mode": "verify-full", "endpoint": "https://user:pw@example.com",
                "secret": "env:RECORDS_PASSWORD"
            }),
            secret: Some("env:RECORDS_PASSWORD".to_owned()),
        };
        assert_eq!(
            location.place(),
            serde_json::json!({
                "type": "records_db", "host": "db.example.com", "port": 6000,
                "database": "state", "schema": "ledger", "prefix": "team"
            })
        );
    }

    #[test]
    fn a_default_written_out_names_the_same_place_as_one_left_out() {
        let place = |document: Value| {
            ControlLocation {
                destination_type: "postgres".to_owned(),
                namespace: "state".to_owned(),
                prefix: String::new(),
                document,
                secret: None,
            }
            .place()
        };
        assert_eq!(
            place(serde_json::json!({"host": "db.example.com", "database": "state"})),
            place(serde_json::json!({
                "host": "DB.Example.com", "database": "state", "port": 5432,
                "target_schema": "clyote"
            })),
        );
        // The record says the schema, so that nobody has to know the default to find it.
        assert_eq!(
            place(serde_json::json!({"host": "db.example.com", "database": "state"})),
            serde_json::json!({
                "type": "postgres", "host": "db.example.com", "database": "state",
                "schema": "clyote"
            })
        );
        // Another server on the same host is another place.
        assert_ne!(
            place(serde_json::json!({"host": "db.example.com", "database": "state"})),
            place(serde_json::json!({
                "host": "db.example.com", "database": "state", "port": 5433
            })),
        );
    }

    /// Tables named after the deployment keep their names when the default schema is written out.
    #[test]
    fn a_default_written_out_keeps_the_name_of_the_deployment() {
        let scope = |document: Value| {
            ControlLocation {
                destination_type: "postgres".to_owned(),
                namespace: "state".to_owned(),
                prefix: String::new(),
                document,
                secret: None,
            }
            .deployment_scope("gcs")
        };
        let named = scope(serde_json::json!({"database": "state"}));
        assert_eq!(
            named,
            scope(serde_json::json!({"database": "state", "target_schema": "clyote"}))
        );
        assert_ne!(
            named,
            scope(serde_json::json!({"database": "state", "target_schema": "public"}))
        );
    }

    #[test]
    fn an_append_to_another_target_is_refused_and_a_stream_with_no_record_goes_on() {
        let target = |table: &str| ExternalTableRef {
            project: String::new(),
            dataset: "sheet_1".to_owned(),
            table: table.to_owned(),
        };
        let orders = commit::stream_key(None, "orders");
        let pointer = CommitPointer {
            external_streams: BTreeMap::from([(
                orders.clone(),
                commit::ExternalStreamView {
                    identity: OutputIdentity {
                        schema: "a".repeat(64),
                        format: "b".repeat(64),
                    },
                    target: target("orders"),
                },
            )]),
            ..CommitPointer::default()
        };
        let targets = BTreeMap::from([
            (orders.clone(), target("orders")),
            (commit::stream_key(None, "customers"), target("customers")),
        ]);
        assert!(refuse_other_targets(&pointer, "sales", &targets).is_ok());
        let _ = crate::sources::failure::take_refused_source();
        let moved = BTreeMap::from([(orders, target("copy_orders"))]);
        assert!(matches!(
            refuse_other_targets(&pointer, "sales", &moved),
            Err(CommitError::AppendIdentityMismatch)
        ));
        let line = crate::sources::failure::take_refused_source().expect("the refusal is noted");
        for said in [
            "stream orders was appended to sheet_1/orders",
            "now names sheet_1/copy_orders",
            "reset state sales.orders",
        ] {
            assert!(line.contains(said), "{said}: {line}");
        }
    }

    #[test]
    fn the_receipt_carries_the_windows_left_and_the_states_dropped_by_the_published_streams() {
        let mut report = ExecutionReport::default();
        assert_eq!(receipt_observations(&report, &[0, 1]), (false, 0));
        report.windows_remaining = true;
        report.partition_states_evicted_by_stream = BTreeMap::from([(0, 3), (1, 4), (2, 50)]);
        assert_eq!(
            receipt_observations(&report, &[0, 1]),
            (true, 7),
            "a stream this run did not publish adds nothing"
        );
    }

    struct Clockwork(Cell<Duration>);

    impl Clock for Clockwork {
        fn now(&self) -> DateTime<Utc> {
            Utc::now()
        }

        fn elapsed(&self) -> Duration {
            self.0.get()
        }

        fn sleep(&mut self, _: Duration) {}
    }

    struct Raised(Cell<bool>);

    impl CancellationPort for Raised {
        fn is_cancelled(&self) -> bool {
            self.0.get()
        }

        fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
            None
        }
    }

    /// Records the timeout of every request it is given.
    struct Timeouts(Vec<Duration>);

    impl HttpPort for Timeouts {
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            timeout: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            self.0.push(timeout);
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: Vec::new(),
            })
        }
    }

    fn request() -> HttpRequest {
        HttpRequest {
            method: crate::execution::HttpMethod::Get,
            url: "https://target.example/".to_owned(),
            headers: BTreeMap::new(),
            body: None,
            json_rpc_id: None,
            transport: HttpTransportOptions::default(),
        }
    }

    #[test]
    fn a_write_request_is_cut_to_the_budget_left_and_refused_once_it_is_spent() {
        let clock = Clockwork(Cell::new(Duration::from_secs(100)));
        let raised = Raised(Cell::new(false));
        let stopped = Cell::new(None);
        let mut inner = Timeouts(Vec::new());
        let mut guard = BoundedWrite {
            inner: &mut inner,
            clock: &clock,
            cancellation: &raised,
            started: Duration::from_secs(100),
            budget: Duration::from_secs(40),
            stopped: &stopped,
        };
        clock.0.set(Duration::from_secs(120));
        guard
            .send(&request(), 1024, Duration::from_secs(30))
            .unwrap();
        clock.0.set(Duration::from_secs(135));
        guard
            .send(&request(), 1024, Duration::from_secs(30))
            .unwrap();
        clock.0.set(Duration::from_secs(140));
        assert!(
            guard
                .send(&request(), 1024, Duration::from_secs(30))
                .is_err()
        );
        assert_eq!(stopped.get(), Some(WriteStop::BudgetSpent));
        assert_eq!(
            inner.0,
            vec![Duration::from_secs(20), Duration::from_secs(5)],
            "each request was cut to the budget left, and the third was not sent"
        );
    }

    #[test]
    fn a_write_request_is_refused_once_the_run_is_cancelled() {
        let clock = Clockwork(Cell::new(Duration::ZERO));
        let raised = Raised(Cell::new(true));
        let stopped = Cell::new(None);
        let mut inner = Timeouts(Vec::new());
        let mut guard = BoundedWrite {
            inner: &mut inner,
            clock: &clock,
            cancellation: &raised,
            started: Duration::ZERO,
            budget: Duration::from_secs(40),
            stopped: &stopped,
        };
        assert!(
            guard
                .send(&request(), 1024, Duration::from_secs(30))
                .is_err()
        );
        assert_eq!(stopped.get(), Some(WriteStop::Cancelled));
        assert!(inner.0.is_empty());
    }
}
