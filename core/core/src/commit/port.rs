//! The control-store port the commit protocol runs against, and its error.
use super::ObjectRef;
use chrono::{DateTime, Utc};

/// The most committed bytes one object may hold when a reader takes it whole. A reader passes it as
/// `max_bytes` to [`CommitControlPort::read_output`] and lowers it with its run's own limit.
pub const MAX_OBJECT_BYTES: usize = 64 * 1024 * 1024;

/// The most rows one committed object may decode to. A reader lowers it with its run's own limit.
pub const MAX_OBJECT_RECORDS: usize = 1_000_000;

/// The most memory that decoding one committed object may retain when a stage or a query reads it
/// as input. A reader lowers it with its own memory share.
pub const MAX_OBJECT_DECODE_MEMORY_BYTES: usize = 512 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitError {
    HistoryRead(super::HistoryReadDiagnostic),
    InvalidPointer,
    InvalidPreparedOutput,
    AppendIdentityMismatch,
    /// The schema drift policy refused a change of the stream's schema, key or cursor, in the
    /// class given. Nothing was written. The stream, field and types are noted by
    /// [`crate::schema_drift::note`].
    SchemaDriftRefused(crate::schema_drift::DriftClass),
    /// `protect` or its key changed on a stream with written rows, and the run cannot replace
    /// them. Nothing was written. The stream and the change are noted by
    /// [`crate::schema_drift::note_diagnostic`].
    ProtectChanged,
    PointerTooLarge,
    /// The compatibility view reader would exceed its documented materialization bound.
    ViewMaterializationLimitExceeded,
    InvalidPipelineId,
    StoreFailure,
    /// Readback saw the generation targeted by the failed write still current.
    PointerWriteNotApplied,
    /// A pointer write may have landed, but its result could not be verified.
    OutcomeUnknown,
    ConcurrentModification,
    SingleStreamRequired,
    FullRefreshOnly,
    IncrementalRequiresAppend,
    CursorIdentityMismatch,
    CursorStateTooLarge,
    Cancelled,
    InvalidLeasePolicy,
    RenewalTooEarly,
    LeaseAlreadyHeld,
    RunAlreadyTerminal,
    LeaseExpired,
    FencedOwner,
    ManifestIntegrity,
    InvalidManifest,
    ProviderReconciliationRequired,
    /// Control state names a destination type or terminal-record prefix that
    /// is neither built in nor registered in this process. Nothing proceeds.
    UnregisteredDestination,
    /// Control state names a destination type or terminal-record prefix this
    /// build declared not compiled. Carries the safe message naming the Cargo
    /// feature that provides the destination. Nothing proceeds.
    AdapterNotCompiled(&'static str),
    /// One history, outcome, or audit entry is too large for any archive
    /// segment, so the pointer cannot shed it.
    ArchiveEntryTooLarge,
    /// A staging listing holds more objects than the operation may retain, so garbage
    /// collection cannot know what is unused and deletes nothing.
    StagingLimitExceeded,
    /// The pointer is at a version that predates the run index, so there is no index to collect.
    RunIndexUnavailable,
    /// A local store holds a write whose directory entry could not be confirmed on disk, and this
    /// read-only handle cannot recover it, so it returns no object. A writable run is needed.
    DurabilityUnconfirmed,
    /// The pipeline holds as many repairs as the pointer may carry; a repair is created only
    /// after an existing one is abandoned.
    RepairLimit,
    /// A new repair's range overlaps an open repair of the same stream.
    RepairOverlap,
    /// No repair of the pipeline has the ID.
    RepairNotFound,
    /// The repair's run holds the pipeline's lease.
    RepairRunning,
    /// The destination holds the control state of a release under the product's former name and
    /// none of this build's: nothing is read, written or migrated.
    FormerNameStore,
    /// The `control` block names a place that holds no commit pointer of the pipeline, and the
    /// default place of the destination holds one: a run would start from nothing.
    ControlMoved,
}

/// The code of [`CommitError::ControlMoved`].
pub const CONTROL_MOVED: &str = "CLY-CONTROL-MOVED";

/// What [`CommitControlPort::recorded_elsewhere`] calls the destination, when the records were
/// beside its data.
pub const DESTINATION_PLACE: &str = "the destination itself, with no control block";

impl CommitError {
    /// The registered diagnostic code of this failure, with no value, path or provider text.
    pub fn code(&self) -> &'static str {
        use super::HistoryReadFailure;
        match self {
            Self::HistoryRead(diagnostic) => match diagnostic.failure {
                HistoryReadFailure::DeadlineExceeded => "CLY-COMMIT-HISTORY-READ-DEADLINE-EXCEEDED",
                HistoryReadFailure::Cancelled => "CLY-COMMIT-HISTORY-READ-CANCELLED",
                HistoryReadFailure::InvalidSegment => "CLY-COMMIT-HISTORY-READ-INVALID-SEGMENT",
                HistoryReadFailure::StorageFailed => "CLY-COMMIT-HISTORY-READ-STORAGE-FAILED",
                HistoryReadFailure::UnregisteredDestination => {
                    "CLY-COMMIT-HISTORY-READ-UNREGISTERED-DESTINATION"
                }
            },
            Self::AdapterNotCompiled(_) => "CLY-COMMIT-DESTINATION-NOT-COMPILED",
            Self::InvalidPointer => "CLY-COMMIT-INVALID-POINTER",
            Self::InvalidPreparedOutput => "CLY-COMMIT-INVALID-PREPARED-OUTPUT",
            Self::AppendIdentityMismatch => "CLY-COMMIT-APPEND-IDENTITY-MISMATCH",
            Self::SchemaDriftRefused(class) => class.code(),
            Self::ProtectChanged => crate::protect::CODE_CHANGED,
            Self::PointerTooLarge => "CLY-COMMIT-POINTER-TOO-LARGE",
            Self::ViewMaterializationLimitExceeded => {
                "CLY-COMMIT-VIEW-MATERIALIZATION-LIMIT-EXCEEDED"
            }
            Self::InvalidPipelineId => "CLY-COMMIT-INVALID-PIPELINE-ID",
            Self::OutcomeUnknown => "CLY-COMMIT-OUTCOME-UNKNOWN",
            Self::StoreFailure | Self::PointerWriteNotApplied => "CLY-COMMIT-STORE-FAILURE",
            Self::ConcurrentModification => "CLY-COMMIT-CONCURRENT-MODIFICATION",
            Self::SingleStreamRequired => "CLY-COMMIT-SINGLE-STREAM-REQUIRED",
            Self::FullRefreshOnly => "CLY-COMMIT-FULL-REFRESH-ONLY",
            Self::IncrementalRequiresAppend => "CLY-COMMIT-INCREMENTAL-REQUIRES-APPEND",
            Self::CursorIdentityMismatch => "CLY-STATE-IDENTITY-MISMATCH",
            Self::CursorStateTooLarge => "CLY-COMMIT-CURSOR-STATE-TOO-LARGE",
            Self::Cancelled => "CLY-COMMIT-CANCELLED",
            Self::InvalidLeasePolicy => "CLY-COMMIT-INVALID-LEASE-POLICY",
            Self::RenewalTooEarly => "CLY-COMMIT-RENEWAL-TOO-EARLY",
            Self::LeaseAlreadyHeld => "CLY-COMMIT-LEASE-ALREADY-HELD",
            Self::RunAlreadyTerminal => "CLY-COMMIT-RUN-ALREADY-TERMINAL",
            Self::LeaseExpired => "CLY-COMMIT-LEASE-EXPIRED",
            Self::FencedOwner => "CLY-COMMIT-FENCED-OWNER",
            Self::ManifestIntegrity => "CLY-COMMIT-RUN-RECORD-INTEGRITY",
            Self::InvalidManifest => "CLY-COMMIT-RUN-RECORD-INVALID",
            Self::ProviderReconciliationRequired => "CLY-COMMIT-PROVIDER-RECONCILIATION-REQUIRED",
            Self::UnregisteredDestination => "CLY-COMMIT-UNREGISTERED-DESTINATION",
            Self::ArchiveEntryTooLarge => "CLY-COMMIT-ARCHIVE-ENTRY-TOO-LARGE",
            Self::StagingLimitExceeded => "CLY-COMMIT-STAGING-LIMIT-EXCEEDED",
            Self::RunIndexUnavailable => "CLY-COMMIT-RUN-INDEX-UNAVAILABLE",
            Self::DurabilityUnconfirmed => "CLY-COMMIT-DURABILITY-UNCONFIRMED",
            Self::RepairLimit => "CLY-REPAIR-LIMIT",
            Self::RepairOverlap => "CLY-REPAIR-OVERLAP",
            Self::RepairNotFound => "CLY-REPAIR-NOT-FOUND",
            Self::RepairRunning => "CLY-REPAIR-RUNNING",
            Self::FormerNameStore => super::FORMER_NAME_STORE,
            Self::ControlMoved => CONTROL_MOVED,
        }
    }
}

impl std::fmt::Display for CommitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for CommitError {}

/// A listing, or a collection built on one, that failed, with how many objects the listing had
/// held by then. Only the count travels with the error: no object name, path or error text.
///
/// A caller that cannot tell how far it got reports `0`, which is also what a failure before the
/// first object reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ListingFailure {
    /// The error the listing, or the step after it, failed with.
    pub error: CommitError,
    /// Objects listed before the failure.
    pub listed_so_far: u64,
}

impl ListingFailure {
    pub fn new(error: CommitError, listed_so_far: u64) -> Self {
        Self {
            error,
            listed_so_far,
        }
    }
}

/// A failure that carries no count: nothing had been listed, or the caller does not know.
impl From<CommitError> for ListingFailure {
    fn from(error: CommitError) -> Self {
        Self::new(error, 0)
    }
}

/// One object of a prefix listing: where it is, which incarnation, when it was last written and
/// how large it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedObject {
    pub path: String,
    pub generation: u64,
    pub updated_at: DateTime<Utc>,
    pub bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionedObject {
    pub bytes: Vec<u8>,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CasResult {
    Written { generation: u64 },
    Conflict,
}

/// Port for immutable records and the mutable visibility pointer.
/// Generations are nonzero numeric incarnation identities, durable across
/// handles and process restarts. A stale generation must never match a later
/// incarnation, even when its bytes are identical.
/// `expected_generation: None` means create only; `Some` matches the exact
/// current incarnation. The historical numeric representation is persisted.
pub trait CommitControlPort: Send {
    /// Canonical immutable namespace of separately composed data storage.
    /// A bound pointer may be claimed only through a store with the same scope.
    /// Adapters without a namespace remain unbound; wrappers forward the underlying value.
    fn object_namespace(&self) -> Option<&str> {
        None
    }

    /// Layout-aware stores must refuse a pointer found only in a retired layout. An absent
    /// pointer permits the lease protocol to initialize a pipeline.
    /// The most bytes [`Self::read`] gives of one record. A commit record over it is never written.
    /// A store that bounds its control reads says so, and a wrapper forwards it.
    fn control_read_limit(&self) -> usize {
        usize::MAX
    }

    fn read(
        &mut self,
        path: &str,
        timeout: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError>;
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, CommitError>;
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<CasResult, CommitError>;

    /// Whether the destination holds the control state of `pipeline_id` as a release under the
    /// product's former name stored it (see [`crate::legacy_store`]). The commit protocol asks only
    /// when the store holds no control state of this build for the pipeline, and refuses the
    /// destination when the answer is yes. A store that has no such marker keeps the default
    /// (`false`); a wrapper forwards the underlying answer.
    fn holds_former_name_store(
        &mut self,
        _pipeline_id: &str,
        _timeout: std::time::Duration,
    ) -> Result<bool, CommitError> {
        Ok(false)
    }

    /// Marks a store that holds records and no data, as the store of a `control` block does: it
    /// keeps no record of where records are. A wrapper forwards it.
    fn keeps_records_only(&mut self) {}

    /// The place that the location record beside the data names for `pipeline_id`, when this store
    /// has to start the pipeline over: it finds no commit pointer and the record names another
    /// place than the one it looks in, or lists this one as left. With `adopt` the record then
    /// names the place the store looks in, and lists the other as left. `prefix` is the
    /// destination prefix to look under, when it is not the store's own. `reset state` asks;
    /// `None` for a store that keeps no such record. A wrapper forwards it.
    ///
    /// # Errors
    /// [`CommitError::ControlMoved`] for a left place that still holds a pointer, for a record
    /// that cannot be read and for one that can list no further place.
    fn recorded_elsewhere(
        &mut self,
        _pipeline_id: &str,
        _prefix: Option<&str>,
        _adopt: bool,
        _timeout: std::time::Duration,
    ) -> Result<Option<String>, CommitError> {
        Ok(None)
    }

    /// The place where the records of `pipeline_id` were, when the record beside the data says a
    /// commit pointer was written in the place this store looks in and there is none: the control
    /// records are lost. With `adopt` the record no longer says so, and the next run starts from
    /// the beginning. `prefix` is as for [`Self::recorded_elsewhere`]. `reset state --start-over`
    /// asks; `None` for a store that keeps no such record. A wrapper forwards it.
    ///
    /// # Errors
    /// The failure of a read or of the write.
    fn records_lost(
        &mut self,
        _pipeline_id: &str,
        _prefix: Option<&str>,
        _adopt: bool,
        _timeout: std::time::Duration,
    ) -> Result<Option<String>, CommitError> {
        Ok(None)
    }

    /// Refuse the place this store looks in when it holds a commit pointer of `pipeline_id` and no
    /// record of the pipeline is beside the data under any of `prefixes`, each as `prefix` of
    /// [`Self::recorded_elsewhere`]: the pointer is of other data. `reset state --start-over`
    /// asks before it changes anything; a store that keeps no such record refuses nothing. A
    /// wrapper forwards it.
    ///
    /// # Errors
    /// [`CommitError::ControlMoved`] for such a pointer, or the failure of a read.
    fn refuse_other_data(
        &mut self,
        _pipeline_id: &str,
        _prefixes: &[Option<String>],
        _timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        Ok(())
    }

    /// Say beside the data that a tool keeps records of its own for `pipeline_id` in the place a
    /// `control` block names, before the first of them is written there. A release that looks for
    /// them beside the data, where it cannot see the new ones, is then refused instead of paying
    /// for the same work again. A store that keeps no record of where records are keeps the
    /// default, which writes nothing. A wrapper forwards it.
    ///
    /// # Errors
    /// [`CommitError::ControlMoved`] for a place the pipeline must not use, or the failure of a
    /// read or of the write.
    fn hold_tool_records(
        &mut self,
        _pipeline_id: &str,
        _timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        Ok(())
    }

    /// Read the record of where the records of `pipeline_id` are again, from the store and not from
    /// what was read before, and refuse a place the pipeline has left
    /// ([`CommitError::ControlMoved`]). Every operation that deletes asks just before it does: a
    /// `reset state` may have moved the pipeline since its pointer was read. A store that keeps no
    /// such record keeps the default, which asks nothing. A wrapper forwards it.
    fn confirm_place(
        &mut self,
        _pipeline_id: &str,
        _timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        Ok(())
    }

    /// Renew or supervise the active run lease before a destination effect,
    /// and bound its timeout so the effect cannot cross the renewal boundary.
    /// Stores without a run lease may keep the default implementation.
    fn supervise_lease(
        &mut self,
        _now: DateTime<Utc>,
        timeout: std::time::Duration,
    ) -> Result<std::time::Duration, CommitError> {
        Ok(timeout)
    }

    /// How long the run lease this store supervises still lasts from `now`, `None` for a store
    /// without a run lease. The commit's writes share it as one deadline.
    fn lease_remaining(&self, _now: DateTime<Utc>) -> Option<std::time::Duration> {
        None
    }

    /// Verify an immutable output object against its exact generation and digest.
    /// A separate data store must resolve any durable incarnation binding and
    /// read that exact version, including after the current key changes.
    /// Control-store adapters override this with a bounded streaming read.
    fn verify_output(
        &mut self,
        _object: &ObjectRef,
        _timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// Maximum number of immutable outputs this store can verify together.
    /// Adapters must keep batches bounded and verify every exact generation.
    fn output_verification_batch_size(&self) -> usize {
        1
    }

    /// Verify an entire batch before publication. The default verifies the objects
    /// sequentially and shares one deadline across every object.
    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        let started = std::time::Instant::now();
        for object in objects {
            let remaining = timeout
                .checked_sub(started.elapsed())
                .filter(|t| !t.is_zero())
                .ok_or(CommitError::StoreFailure)?;
            self.verify_output(object, remaining)?;
        }
        Ok(())
    }

    /// Whether this store can list objects by prefix and delete one exact generation
    /// ([`Self::list_objects`], [`Self::delete_object_generation`]). Garbage collection of
    /// control objects (the run index) only runs against a store that says so; the default
    /// does not, and a store that cannot report when an object was written must not.
    fn collects_objects(&self) -> bool {
        false
    }

    /// Every object whose name starts with `prefix`, with its generation and the time it was last
    /// written. Fails with `StagingLimitExceeded` rather than return more than `max_objects`.
    /// A store that does not list objects fails with `StoreFailure`.
    fn list_objects(
        &mut self,
        _prefix: &str,
        _max_objects: usize,
        _timeout: std::time::Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// Delete exactly this generation of `path`: a newer incarnation stays. `false` when that
    /// generation is no longer the object (already deleted, or rewritten since). Generation zero
    /// never means "latest".
    fn delete_object_generation(
        &mut self,
        _path: &str,
        _generation: u64,
        _timeout: std::time::Duration,
    ) -> Result<bool, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// Read the exact immutable output generation after validating its ref.
    /// Adapters must enforce `max_bytes` while streaming, before buffering.
    fn read_output(
        &mut self,
        _object: &ObjectRef,
        _max_bytes: usize,
        _timeout: std::time::Duration,
    ) -> Result<Vec<u8>, CommitError> {
        Err(CommitError::StoreFailure)
    }
}

/// A control store a destination hands out by its trait (`DestinationRuntime::open_control`): every
/// method, the defaulted ones included, goes to the store inside, so it keeps its listing, deletion
/// and verification support.
impl CommitControlPort for Box<dyn CommitControlPort> {
    fn object_namespace(&self) -> Option<&str> {
        (**self).object_namespace()
    }

    fn control_read_limit(&self) -> usize {
        (**self).control_read_limit()
    }

    fn read(
        &mut self,
        path: &str,
        timeout: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        (**self).read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, CommitError> {
        (**self).create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        (**self).compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn holds_former_name_store(
        &mut self,
        pipeline_id: &str,
        timeout: std::time::Duration,
    ) -> Result<bool, CommitError> {
        (**self).holds_former_name_store(pipeline_id, timeout)
    }

    fn keeps_records_only(&mut self) {
        (**self).keeps_records_only();
    }

    fn recorded_elsewhere(
        &mut self,
        pipeline_id: &str,
        prefix: Option<&str>,
        adopt: bool,
        timeout: std::time::Duration,
    ) -> Result<Option<String>, CommitError> {
        (**self).recorded_elsewhere(pipeline_id, prefix, adopt, timeout)
    }

    fn records_lost(
        &mut self,
        pipeline_id: &str,
        prefix: Option<&str>,
        adopt: bool,
        timeout: std::time::Duration,
    ) -> Result<Option<String>, CommitError> {
        (**self).records_lost(pipeline_id, prefix, adopt, timeout)
    }

    fn refuse_other_data(
        &mut self,
        pipeline_id: &str,
        prefixes: &[Option<String>],
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        (**self).refuse_other_data(pipeline_id, prefixes, timeout)
    }

    fn hold_tool_records(
        &mut self,
        pipeline_id: &str,
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        (**self).hold_tool_records(pipeline_id, timeout)
    }

    fn confirm_place(
        &mut self,
        pipeline_id: &str,
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        (**self).confirm_place(pipeline_id, timeout)
    }

    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: std::time::Duration,
    ) -> Result<std::time::Duration, CommitError> {
        (**self).supervise_lease(now, timeout)
    }

    fn lease_remaining(&self, now: DateTime<Utc>) -> Option<std::time::Duration> {
        (**self).lease_remaining(now)
    }

    fn verify_output(
        &mut self,
        object: &ObjectRef,
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        (**self).verify_output(object, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        (**self).output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        (**self).verify_outputs(objects, timeout)
    }

    fn collects_objects(&self) -> bool {
        (**self).collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: std::time::Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        (**self).list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: std::time::Duration,
    ) -> Result<bool, CommitError> {
        (**self).delete_object_generation(path, generation, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: std::time::Duration,
    ) -> Result<Vec<u8>, CommitError> {
        (**self).read_output(object, max_bytes, timeout)
    }
}

/// A control store whose every call ends by one instant, fixed when it is built. The timeout of a
/// call is the smaller of what it asked for and what is left, and a call made with nothing left
/// fails with `LeaseExpired` without reaching the store. It makes the several calls of one step
/// (a renewal, the writes of a commit) share one deadline instead of each taking its own timeout.
pub struct UntilDeadline<'a, S: ?Sized> {
    store: &'a mut S,
    deadline: Option<std::time::Instant>,
}

impl<'a, S: ?Sized> UntilDeadline<'a, S> {
    /// `store`, ending `remaining` from now. A time the clock cannot hold is spent already.
    pub fn within(store: &'a mut S, remaining: std::time::Duration) -> Self {
        let now = std::time::Instant::now();
        Self {
            store,
            deadline: Some(now.checked_add(remaining).unwrap_or(now)),
        }
    }

    /// `store`, ending `remaining` from now, or with no bound when `remaining` is `None`.
    pub fn within_or_unbounded(store: &'a mut S, remaining: Option<std::time::Duration>) -> Self {
        match remaining {
            Some(remaining) => Self::within(store, remaining),
            None => Self {
                store,
                deadline: None,
            },
        }
    }

    fn timeout(&self, requested: std::time::Duration) -> Result<std::time::Duration, CommitError> {
        match self.deadline {
            None => Ok(requested),
            Some(deadline) => {
                let left = deadline.saturating_duration_since(std::time::Instant::now());
                Some(left.min(requested))
                    .filter(|timeout| !timeout.is_zero())
                    .ok_or(CommitError::LeaseExpired)
            }
        }
    }
}

impl<S: CommitControlPort + ?Sized> CommitControlPort for UntilDeadline<'_, S> {
    fn object_namespace(&self) -> Option<&str> {
        self.store.object_namespace()
    }

    fn control_read_limit(&self) -> usize {
        self.store.control_read_limit()
    }

    fn read(
        &mut self,
        path: &str,
        timeout: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn lease_remaining(&self, now: DateTime<Utc>) -> Option<std::time::Duration> {
        self.store.lease_remaining(now)
    }

    fn holds_former_name_store(
        &mut self,
        pipeline_id: &str,
        timeout: std::time::Duration,
    ) -> Result<bool, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.holds_former_name_store(pipeline_id, timeout)
    }

    fn confirm_place(
        &mut self,
        pipeline_id: &str,
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.confirm_place(pipeline_id, timeout)
    }

    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: std::time::Duration,
    ) -> Result<std::time::Duration, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.supervise_lease(now, timeout)
    }

    fn verify_output(
        &mut self,
        object: &ObjectRef,
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.verify_output(object, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.store.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.verify_outputs(objects, timeout)
    }

    fn collects_objects(&self) -> bool {
        self.store.collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: std::time::Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: std::time::Duration,
    ) -> Result<bool, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store
            .delete_object_generation(path, generation, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: std::time::Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.read_output(object, max_bytes, timeout)
    }
}
