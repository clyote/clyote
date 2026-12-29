//! The destination runtime port. The CLI selects a destination by registry
//! lookup ([`runtime`]) and never by its type string: a runtime owns the run
//! path, the local control rules, the prepared state and the output text of its
//! destination. It sits beside [`super::DestinationContract`], which answers the
//! offline configuration questions.
use std::any::Any;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::ValidatedConfiguration;
use crate::commit::{ExternalTableRef, RunFailure, RunManifest};
use crate::execution::{
    CancellationPort, Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse,
    HttpStreamResponse, HttpTransportOptions, Limits, SecretBackend, SecretValue, SecretWritePort,
};

/// The outcome of a run: the manifest and whether the run was reused, or why it failed.
pub type RunResult = Result<(RunManifest, bool), RunFailure>;

/// Whether a destination needs a local control database selected by the caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalControl {
    /// The destination keeps no local control state.
    Unsupported,
    /// The caller must select a local control database.
    Required,
    /// A local database may be selected; without it the runtime uses `control_bucket`.
    Optional,
}

/// Everything a destination needs to open its control store.
pub struct ControlRequest<'a> {
    /// The loaded Pipeline: the destination document, its type and the pipeline id.
    pub loaded: &'a ValidatedConfiguration,
    /// Resolves the secrets the destination document names. A destination that needs none never
    /// calls it.
    pub secrets: &'a mut dyn SecretBackend,
    /// The value of `CLYOTE_CONTROL_BUCKET`, which a type that keeps its control records in a bucket
    /// apart from its data reads exactly as its run does.
    pub configured_bucket: Option<String>,
    pub access: super::ControlAccess,
}

/// Everything one run needs from its caller.
pub struct RunInvocation<'a> {
    pub loaded: &'a ValidatedConfiguration,
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub owner: &'a str,
    pub limits: &'a Limits,
    pub deadline_seconds: u64,
    /// The memory and CPUs of the instance the process runs in, when a limit is known. A runtime
    /// that derives its own resource settings from the instance reads it here.
    pub instance: Option<crate::execution::InstanceLimits>,
    /// Empty when the control state is managed by the adapter.
    pub control_bucket: &'a str,
    pub control_database: Option<&'a Path>,
    pub http: &'a mut dyn HttpPort,
    pub secrets: &'a mut dyn SecretBackend,
    pub clock: &'a mut dyn Clock,
    pub cancellation: &'a dyn CancellationPort,
}

/// Everything `prepare` needs from its caller.
pub struct PrepareInvocation<'a> {
    pub loaded: &'a ValidatedConfiguration,
    pub control_database: Option<&'a Path>,
    /// Empty when no control bucket applies. Same meaning as `RunInvocation::control_bucket`.
    pub control_bucket: &'a str,
    pub secrets: &'a mut dyn SecretBackend,
}

/// The code of a destination that does not take part in a repair.
pub const REPAIR_DESTINATION_UNSUPPORTED: &str = "CLY-REPAIR-DESTINATION-UNSUPPORTED";

/// The cursor column of a table destination as a repair's window bounds meet it: the name of its
/// type, and the smallest step of time the column holds, in microseconds (a timestamp of
/// microseconds holds 1, a date holds a whole day).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairCursorColumn {
    /// The type as the destination spells it, for a refusal's message.
    pub sql_type: String,
    /// A bound the column holds is a whole multiple of this many microseconds since the epoch.
    pub unit_micros: i64,
}

impl RepairCursorColumn {
    /// A column of `sql_type` that holds instants a whole `unit_micros` apart.
    pub fn new(sql_type: impl Into<String>, unit_micros: i64) -> Self {
        Self {
            sql_type: sql_type.into(),
            unit_micros,
        }
    }
}

/// Everything a table destination needs to count a stream's rows per day for `repair plan`.
pub struct RepairCountRequest<'a> {
    pub loaded: &'a ValidatedConfiguration,
    pub secrets: &'a mut dyn SecretBackend,
    /// The stream key as the commit pointer stores it.
    pub stream: &'a str,
    /// The stream's cursor field: the column whose UTC day the counts group by.
    pub cursor_field: &'a str,
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    /// The repair compares keys (`skip_existing` or `when_changed`) and never replaces a period, so
    /// the plan needs the table's total whatever the cursor column's type: a column that cannot be
    /// grouped by day then gives the total and no days ([`RepairTableCounts::daily_unavailable`]).
    pub key_only: bool,
}

/// Rows of a stream's table by the UTC day of its cursor column.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RepairTableCounts {
    /// Rows per day inside the requested range.
    pub days: std::collections::BTreeMap<chrono::NaiveDate, u64>,
    /// Rows of the whole table, whatever their day.
    pub total_rows: u64,
    /// The cursor column cannot be grouped by day, so `days` is empty and says nothing: only the
    /// total is known. Set for a key-only repair on a table whose cursor column is not a date or
    /// a timestamp.
    pub daily_unavailable: bool,
}

/// Adapter-owned state kept between `prepare` and `run`.
pub type Prepared = Box<dyn Any + Send>;

/// What a destination prints, and adds to `--json`, for a succeeded run.
pub struct RunOutputs {
    /// Human lines for a succeeded run, in print order.
    pub lines: Vec<String>,
    /// Extra keys of the `--json` result.
    pub json: Vec<(&'static str, Value)>,
}

/// Builds a secret backend on demand. A destination that needs none never calls it.
pub type SecretSource<'a> = &'a dyn Fn() -> Result<Box<dyn SecretBackend>, &'static str>;

/// The key of the stream `loaded` selects first. A repair loads one stream, and the checks of its
/// columns read the schema of that stream.
#[must_use]
pub fn repaired_stream(loaded: &ValidatedConfiguration) -> String {
    loaded
        .plan
        .selected_stream_descriptors()
        .into_iter()
        .next()
        .map(|stream| stream.stream_key)
        .unwrap_or_default()
}

/// The run-time behavior of one registered destination. Every method except `run`
/// and `describe_outputs` has a default that suits a destination without that feature.
pub trait DestinationRuntime: Send + Sync {
    fn local_control(&self) -> LocalControl {
        LocalControl::Unsupported
    }

    fn validate_control_database(&self, _path: &Path) -> Result<(), &'static str> {
        Ok(())
    }

    fn prepare(
        &self,
        _invocation: PrepareInvocation<'_>,
    ) -> Result<Option<Prepared>, &'static str> {
        Ok(None)
    }

    /// Whether a source that resolves streams over HTTP may run with this destination's credentials.
    fn allows_dynamic_resolution(&self) -> bool {
        true
    }

    /// Called after the full load; may compare the loaded document with what `prepare` captured.
    fn verify_loaded(
        &self,
        _loaded: &ValidatedConfiguration,
        _prepared: Option<&Prepared>,
    ) -> Result<(), &'static str> {
        Ok(())
    }

    fn run(&self, invocation: RunInvocation<'_>, prepared: Option<&Prepared>) -> RunResult;

    /// `Ok(Some(bucket))` when the destination keeps run state in a configured bucket.
    fn control_bucket(&self, _configured: Option<String>) -> Result<Option<String>, &'static str> {
        Ok(None)
    }

    /// Whether `status` can read this destination's run state from the bucket `control_bucket` names. A
    /// destination whose bucket holds its own control store, not the one `status` reads, answers false.
    fn status_reads_bucket(&self) -> bool {
        true
    }

    /// Whether this destination has an object store that [`open_store`](Self::open_store) opens,
    /// for a tool that reads and writes beside a run. Offline: it opens nothing.
    fn opens_store(&self) -> bool {
        false
    }

    /// Opens the store of this destination for a tool that reads and writes beside a run: its
    /// control records under the destination prefix's hidden root, or its data objects by their
    /// full names. `Ok(None)` when an access other than [`StoreAccess::Create`] finds nothing yet.
    ///
    /// # Errors
    /// [`StoreRefusal::Unsupported`] when the destination has no such store (the default).
    fn open_store(
        &self,
        _request: super::StoreRequest<'_>,
    ) -> Result<Option<super::DestinationStore>, super::StoreRefusal> {
        Err(super::StoreRefusal::Unsupported)
    }

    /// Whether the `control` block of another destination can name a store of this type: the path
    /// and message of the first setting that is not usable. Offline: it opens nothing. The default
    /// is a store named by its bucket, container or directory.
    ///
    /// # Errors
    /// The path in the destination document and a stable message.
    fn check_control_location(&self, settings: &Value) -> Result<(), (&'static str, &'static str)> {
        if ["bucket", "container", "path"]
            .iter()
            .any(|field| settings.get(field).is_some())
        {
            Ok(())
        } else {
            Err((
                "/control",
                "The control location needs the bucket, container or directory of its store.",
            ))
        }
    }

    /// Opens the store a `control` block of another destination names. The default is
    /// [`open_store`](Self::open_store).
    ///
    /// # Errors
    /// As [`open_store`](Self::open_store).
    fn open_control_store(
        &self,
        request: super::StoreRequest<'_>,
    ) -> Result<Option<super::DestinationStore>, super::StoreRefusal> {
        self.open_store(request)
    }

    /// Notes the destination prefix of a pipeline, so the URIs this destination reports for its
    /// runs name it. A tool that runs beside a run calls it before it reports a run's URIs. The
    /// default notes nothing.
    fn remember_prefix(&self, _pipeline_id: &str, _prefix: &str) {}

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs;

    /// Whether this destination takes part in a repair of the pipeline's one stream: `Ok` when its
    /// `run` can carry a plan that has a repair (see `ExecutionPlan::set_repair`) and
    /// the destination contract's `open_control` opens the commit pointer a repair reads. A
    /// destination that does not implement the repair port keeps this default, and `repair plan`
    /// and `repair run` refuse it before anything is read with `CLY-REPAIR-DESTINATION-UNSUPPORTED`.
    ///
    /// A repair is a run: `run` receives the plan with its repair set and commits each window
    /// through the destination's own commit (the object destinations through the commit pointer; a
    /// database destination in one transaction per window of its control tables).
    fn repair_support(&self, _loaded: &ValidatedConfiguration) -> Result<(), &'static str> {
        Err(REPAIR_DESTINATION_UNSUPPORTED)
    }

    /// Whether a repair of `dedup` can be written into this destination's table for a stream with this
    /// cursor field and primary key, checked before any request: the refusal code otherwise. Object
    /// destinations keep the default.
    fn repair_dedup_support(
        &self,
        _loaded: &ValidatedConfiguration,
        _dedup: crate::commit::RepairDedup,
        _cursor_field: &str,
        _primary_key: &[Vec<String>],
    ) -> Result<(), &'static str> {
        Ok(())
    }

    /// The type of the stream's cursor column in this destination's table, as a repair's window
    /// bounds meet it. `None` when the destination has no such column to compare against (an object
    /// destination, or a column that is not a date or a timestamp, which other checks refuse).
    fn repair_cursor_column(
        &self,
        _loaded: &ValidatedConfiguration,
        _cursor_field: &str,
    ) -> Option<RepairCursorColumn> {
        None
    }

    /// The rows of the stream's table per UTC day of its cursor column, for `repair plan --count
    /// metadata` and `--count data`. `Ok(None)` for a destination that counts through the commit
    /// pointer's view (the object destinations). A table that does not exist yet counts as empty.
    fn repair_table_counts(
        &self,
        _request: RepairCountRequest<'_>,
    ) -> Result<Option<RepairTableCounts>, &'static str> {
        Ok(None)
    }

    /// URI of a run's manifest object, for `--json` and `status`, when the destination keeps one.
    fn manifest_uri(
        &self,
        _destination_bucket: &str,
        _pipeline_id: &str,
        _run_id: &str,
    ) -> Option<String> {
        None
    }

    /// A local control database that the destination's own document names.
    fn control_database_path(&self, _loaded: &ValidatedConfiguration) -> Option<PathBuf> {
        None
    }

    /// Offline checks of the destination document that `destination check` and `write` share,
    /// such as a bucket name or the record schema, before any effect.
    fn validate_document(&self, _destination: &Value) -> Result<(), &'static str> {
        Ok(())
    }

    /// The table that holds the rows of `stream_key`, for a destination that keeps each stream in
    /// a table of a database that [`open_tables`](Self::open_tables) reads.
    fn table_name(&self, _loaded: &ValidatedConfiguration, _stream_key: &str) -> Option<String> {
        None
    }

    /// Whether [`open_tables`](Self::open_tables) reads the rows of this destination.
    fn reads_tables(&self) -> bool {
        false
    }

    /// Whether the destination is a database file on this machine, which is looked at without
    /// signing in anywhere. A server that keeps tables is not one.
    fn is_database_file(&self) -> bool {
        false
    }

    /// Opens the committed tables of the destination for reading only, for `query` and `export`:
    /// nothing is created, claimed or written. `Ok(None)` when nothing was ever written. `secrets`
    /// resolves the references the destination block names, for a destination that signs in.
    ///
    /// # Errors
    /// A sentence that names the database and says why it could not be opened.
    fn open_tables(
        &self,
        _loaded: &ValidatedConfiguration,
        _secrets: SecretSource<'_>,
    ) -> Result<Option<Box<dyn CommittedTables>>, String> {
        Err("This destination type has no tables that can be read here.".to_owned())
    }

    /// What two Pipelines or stages must share to be read over one connection: every setting that
    /// says which database is reached and who reads it. `None` when it cannot be told, and then
    /// nothing is shared.
    fn tables_place(&self, _loaded: &ValidatedConfiguration) -> Option<String> {
        None
    }

    /// Why the destination that `destination` names cannot be used now, in one or two sentences
    /// that name the path or the `host:port` and the reason of the system. Asked after a failure
    /// and by `check`; it writes nothing that stays and never names a secret value. `None` when
    /// nothing is seen to be wrong with reaching it.
    fn unreachable_reason(&self, _destination: &Value) -> Option<String> {
        None
    }

    /// Bounded live check. `secrets` builds a backend only when the destination needs one. A
    /// type with no check of its own answers [`Access::NotChecked`]: it is not a failure.
    fn check(
        &self,
        _destination: &Value,
        _secrets: SecretSource<'_>,
        _timeout: Duration,
    ) -> Result<Access, &'static str> {
        Ok(Access::NotChecked)
    }
}

/// A table the commit pointer of a pipeline names.
#[derive(Clone, Copy, Debug)]
pub struct CommittedTable<'a> {
    /// The pipeline that wrote the table, `<stage>--<table>` for a stage.
    pub pipeline_id: &'a str,
    /// Where its committed rows are.
    pub target: &'a ExternalTableRef,
}

/// The whole numbers of one column that a read gave as the nearest double, which is another number.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoundedIntegers {
    /// The table as a person reads it.
    pub table: String,
    pub column: String,
    pub values: u64,
}

impl RoundedIntegers {
    /// The line of standard error a program reads.
    #[must_use]
    pub fn event(&self) -> Value {
        serde_json::json!({
            "severity": "WARNING",
            "message": self.message(),
            "rounded": {"table": self.table, "column": self.column, "values": self.values},
        })
    }

    /// What a person and a program are told.
    #[must_use]
    pub fn message(&self) -> String {
        let Self {
            table,
            column,
            values,
        } = self;
        use crate::product::header::{DECIMAL_PRECISION, DECIMAL_SCALE};
        format!(
            "{values} whole number(s) of the column {column} of {table} are past 2^53 and were read as the nearest double, which is another number. To read them exactly, declare `format: decimal` with `{DECIMAL_PRECISION}` and `{DECIMAL_SCALE}`, and alter the column of a table already loaded to that `numeric(precision,scale)`."
        )
    }
}

/// Stops, from another thread, the statement that a reading of database tables waits for.
pub type CancelReading = Box<dyn FnOnce() + Send>;

/// The rows of one destination that keeps them in tables of a database, open for reading only.
pub trait CommittedTables: Send {
    /// The control records of the database: the commit pointer of each pipeline.
    fn control(&mut self) -> &mut super::DestinationStore;

    /// What stops the statement the reading waits for, for a command that stops waiting for it.
    /// `None` where a page is soon read, and so is waited for.
    fn canceller(&self) -> Option<CancelReading> {
        None
    }

    /// The columns of `table` as a JSON Schema object, the record's JSON column left out: it is
    /// in every row. `None` when the database has no such table.
    ///
    /// # Errors
    /// A sentence with no value of a row.
    fn schema(&mut self, table: CommittedTable<'_>) -> Result<Option<Value>, String>;

    /// The rows `table` holds.
    ///
    /// # Errors
    /// A sentence with no value of a row.
    fn rows(&mut self, table: CommittedTable<'_>) -> Result<u64, String>;

    /// Starts to read the rows of `table`, and gives the scan an id of its own: the same table
    /// may be scanned more than once at a time.
    ///
    /// # Errors
    /// A sentence with no value of a row.
    fn scan(&mut self, table: CommittedTable<'_>) -> Result<u64, String>;

    /// Some more rows of the scan as JSON objects; `None` when no row is left. A page may be
    /// empty before the end.
    ///
    /// # Errors
    /// A sentence with no value of a row.
    fn page(&mut self, scan: u64) -> Result<Option<Vec<Value>>, String>;

    /// Ends the scan, which may have rows left.
    fn close(&mut self, scan: u64);

    /// Whether [`Self::rows`] answers without reading the table through. A reader that shows
    /// only the first rows of a table does not ask one that would.
    fn counts_cheaply(&self) -> bool {
        true
    }

    /// Ends what the reading holds on the database, such as its transaction and the locks of
    /// its tables. Nothing is read after it.
    fn release(&mut self) {}

    /// The columns in which the pages read so far changed a whole number, none for a destination
    /// that reads every number as it holds it (the default).
    fn rounded(&self) -> Vec<RoundedIntegers> {
        Vec::new()
    }
}

/// What a check of a destination found, when it refused nothing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Access {
    /// The destination answered and accepted the access a run needs.
    Reached,
    /// This destination type has no access check: nothing was asked, and the first run proves it.
    NotChecked,
}

type RuntimeEntry = (&'static str, Arc<dyn DestinationRuntime>);

/// Runtimes in registration order. Independent of the destination registry, so
/// registering a runtime changes no `DestinationRegistration`.
static RUNTIMES: RwLock<Vec<RuntimeEntry>> = RwLock::new(Vec::new());

/// Register the runtime of a destination type. Returns `false`, changing nothing,
/// when the type already has one.
pub fn register_runtime(
    destination_type: &'static str,
    runtime: Arc<dyn DestinationRuntime>,
) -> bool {
    let mut runtimes = RUNTIMES.write().unwrap_or_else(PoisonError::into_inner);
    if runtimes.iter().any(|(kind, _)| *kind == destination_type) {
        return false;
    }
    runtimes.push((destination_type, runtime));
    true
}

/// The runtime registered for a destination type.
pub fn runtime(destination_type: &str) -> Option<Arc<dyn DestinationRuntime>> {
    RUNTIMES
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|(kind, _)| *kind == destination_type)
        .map(|(_, runtime)| Arc::clone(runtime))
}

/// Every registered runtime type, in registration order.
pub fn registered_runtime_types() -> Vec<&'static str> {
    RUNTIMES
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .map(|(kind, _)| *kind)
        .collect()
}

/// Forwards the `HttpPort` methods, the defaulted ones included, so a wrapped
/// transport keeps its streaming and worker support.
pub struct DynHttp<'a>(pub &'a mut dyn HttpPort);

impl HttpPort for DynHttp<'_> {
    // Defaulted in the port: forwarded, so an override is not replaced by the default.
    fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
        self.0.supports_transport_options(options)
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.0.send(request, max_bytes, timeout)
    }

    // Defaulted in the port: forwarded, so a limit under this handle knows a token request.
    fn send_for_token(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.0.send_for_token(request, max_bytes, timeout)
    }

    // Defaulted in the port: forwarded, so a recorder under this handle learns the token.
    fn credential_obtained(&mut self, value: &str) {
        self.0.credential_obtained(value);
    }

    fn may_pass_sample_window(&self, stream: &str) -> bool {
        self.0.may_pass_sample_window(stream)
    }

    fn sample_window_passed(&mut self, stream: &str) {
        self.0.sample_window_passed(stream);
    }

    // Defaulted in the port: forwarded, so a lazy body stays lazy.
    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        self.0.send_streaming(request, max_bytes, timeout)
    }

    // Defaulted in the port: forwarded, so the runner still reads bodies incrementally.
    fn streams_bodies(&self) -> bool {
        self.0.streams_bodies()
    }

    // Defaulted in the port: forwarded, so upgrade protocols such as WebSocket keep the socket.
    fn open_socket(
        &mut self,
        url: &str,
        timeout: Duration,
    ) -> Result<Box<dyn crate::execution::BidirectionalStream>, ExecutionError> {
        self.0.open_socket(url, timeout)
    }

    // Defaulted in the port: forwarded, so workers keep their own transport handles.
    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        self.0.fork_for_worker()
    }

    // Defaulted in the port: forwarded, so a transport that presents a client certificate keeps
    // it, and one that cannot keeps refusing.
    fn install_client_identity(&mut self, pem: &[u8]) -> Result<(), ExecutionError> {
        self.0.install_client_identity(pem)
    }

    // Defaulted in the port: forwarded, so a transport with gRPC keeps it.
    fn open_grpc_stream(
        &mut self,
        call: &crate::execution::GrpcCall,
    ) -> Result<Box<dyn crate::execution::GrpcMessages>, crate::execution::GrpcFailure> {
        self.0.open_grpc_stream(call)
    }
}

/// Forwards `access` and `writer`, so a wrapped backend keeps its write side.
pub struct DynSecrets<'a>(pub &'a mut dyn SecretBackend);

impl SecretBackend for DynSecrets<'_> {
    fn access(&mut self, resource: &str, timeout: Duration) -> Result<SecretValue, ExecutionError> {
        self.0.access(resource, timeout)
    }

    // Defaulted in the port: forwarded, so a read-only inner backend stays read-only.
    fn writer(&mut self) -> Option<&mut dyn SecretWritePort> {
        self.0.writer()
    }

    fn failure_class(&self, error: &ExecutionError) -> crate::execution::SecretClass {
        self.0.failure_class(error)
    }
}

/// Forwards `now`, `elapsed`, `sleep`, `jitter_unit` and `fork_for_worker`.
pub struct DynClock<'a>(pub &'a mut dyn Clock);

impl Clock for DynClock<'_> {
    fn now(&self) -> DateTime<Utc> {
        self.0.now()
    }

    fn elapsed(&self) -> Duration {
        self.0.elapsed()
    }

    fn sleep(&mut self, duration: Duration) {
        self.0.sleep(duration);
    }

    // Defaulted in the port: forwarded, so the inner clock's draws reach the retry waits.
    fn jitter_unit(&self) -> f64 {
        self.0.jitter_unit()
    }

    // Defaulted in the port: forwarded, so a forking inner clock keeps its shared origin.
    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        self.0.fork_for_worker()
    }
}

/// Forwards `is_cancelled` and `fork_for_worker`.
pub struct DynCancellation<'a>(pub &'a dyn CancellationPort);

impl CancellationPort for DynCancellation<'_> {
    fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }

    // Defaulted in the port: forwarded, so a worker-safe inner signal stays worker-safe.
    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        self.0.fork_for_worker()
    }
}

#[cfg(test)]
#[path = "../../tests/unit/destinations/runtime/tests.rs"]
mod tests;
