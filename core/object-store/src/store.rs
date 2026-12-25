//! The object store: the control store and the output object store over a [`StorageClient`].
//! Every object destination shares it; a provider supplies only the client.
mod location;

use crate::client::{ListingFailure, StorageClient};
use clyote_core::{
    commit::hidden_area::{
        OUTPUT_OWNER_DIR, control_object_name, hidden_root, is_control_path, logical_control_path,
        staging_root,
    },
    commit::{CasResult, CommitControlPort, CommitError, VersionedObject},
    destinations::DeclaredControl,
    execution::{ExecutionError, ObjectPort},
    legacy_store::former_pointer_object,
};
use std::time::Duration;

/// What a staging collection found and, when it deleted, what became of each object.
#[derive(Debug, Default)]
pub struct StagingGarbage {
    /// Objects the listing of the pipeline's staging prefix held.
    pub listed: u64,
    /// Unreferenced objects, when nothing was deleted.
    pub found: Vec<clyote_core::commit::StagedListing>,
    pub deleted: Vec<clyote_core::commit::StagedListing>,
    /// Already gone, or rewritten since it was listed.
    pub skipped: Vec<clyote_core::commit::StagedListing>,
    pub failed: Vec<clyote_core::commit::StagedListing>,
    /// Unreferenced objects whose deletion never began because the shared deadline passed or
    /// the operation was cancelled; they are untouched.
    pub not_attempted: Vec<clyote_core::commit::StagedListing>,
    /// Why deletion stopped early, when it did.
    pub stopped: Option<clyote_core::commit::HistoryReadDiagnostic>,
}

/// Bounds of one staging collection. `timeout` is the budget of the whole operation (listing,
/// reference traversal and every deletion share it) and also caps each single storage call.
pub struct StagingGcOptions<'a> {
    pub min_age: Duration,
    pub delete: bool,
    pub timeout: Duration,
    /// The most objects the listing may hold; more fails the collection before any read of
    /// history or any deletion, since the unused objects could not be told apart.
    pub max_listed_objects: usize,
    /// Observed between storage calls; a call in flight ends within the remaining budget.
    pub cancellation: Option<&'a dyn clyote_core::execution::CancellationPort>,
}

/// Opens another handle of a store for one writing thread.
type Writers = std::sync::Arc<dyn Fn() -> Option<Box<dyn ObjectPort + Send>> + Send + Sync>;

pub struct ObjectStore<C> {
    pub bucket: String,
    /// The hidden root control records live under: `[<prefix>/]_clyote`.
    pub control_root: String,
    pub client: C,
    /// Where this store lands raw files, when the run's pipeline declares any.
    file_sinks: Option<std::sync::Arc<dyn clyote_core::execution::FileSinkProvider>>,
    /// What opens another handle of this store for a writing thread, when the run may have them.
    writers: Option<Writers>,
    /// Where the control records are, when a `control` block names a place other than this bucket.
    elsewhere: Option<Elsewhere>,
    /// Set for the store of a destination's data, which keeps the records of where control
    /// records are ([`location`]).
    records_read: Option<location::Records>,
}

/// The control records of a destination whose `control` block names another place. Every record
/// path of the commit protocol goes there. Data objects stay in this bucket.
struct Elsewhere {
    declared: DeclaredControl,
    /// `[<prefix>/]data/`, `[<prefix>/]raw/` and `[<prefix>/]_clyote/staging/`, under which the
    /// data objects lie.
    data: [String; 3],
    /// The refusal of a moved location was printed.
    reported: bool,
}

impl Elsewhere {
    /// A record path, and not a data object of a destination whose prefix reads as one.
    fn holds(&self, path: &str) -> bool {
        let record = is_control_path(path)
            || path
                .strip_prefix(OUTPUT_OWNER_DIR)
                .is_some_and(|rest| rest.starts_with('/'));
        record && !self.data.iter().any(|root| path.starts_with(root.as_str()))
    }
}

impl<C: StorageClient> ObjectStore<C> {
    /// A store of `bucket` whose control records lie under `_clyote/` at the bucket root: the
    /// right root for a destination without a prefix and for a data-only store. A destination
    /// with a prefix opens its control store with [`Self::in_prefix`].
    pub fn new(bucket: String, client: C) -> Self {
        Self {
            bucket,
            control_root: hidden_root(""),
            client,
            file_sinks: None,
            writers: None,
            elsewhere: None,
            records_read: None,
        }
    }

    /// The store of a destination's data: its control records are in the place a `control` block
    /// names, when the document declares one ([`clyote_core::destinations::declared_control`]),
    /// and it keeps the record of where they are.
    #[must_use]
    pub fn with_declared_control(mut self, declared: Option<DeclaredControl>) -> Self {
        self.elsewhere = declared.map(|declared| {
            let prefix = declared.data_prefix.trim_matches('/');
            let published = |area: &str| {
                if prefix.is_empty() {
                    format!("{area}/")
                } else {
                    format!("{prefix}/{area}/")
                }
            };
            let staging = format!("{}/", staging_root(prefix));
            Elsewhere {
                data: [
                    published(crate::flat_parts::DATA_AREA),
                    published(crate::flat_parts::RAW_AREA),
                    staging,
                ],
                declared,
                reported: false,
            }
        });
        self.records_read = Some(location::Records::default());
        self
    }

    /// Refuse, before a run reads anything, a place that `pipeline_id` has left, a declared place
    /// whose commit pointer of it is of other data or is lost, and a declared place that holds none
    /// while this bucket holds one. Without a declared place no pointer is read here: only the record beside
    /// the data.
    ///
    /// # Errors
    /// [`CommitError::ControlMoved`], or the failure of the read.
    pub fn refuse_moved_control(
        &mut self,
        pipeline_id: &str,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        let path = clyote_core::commit::pointer_path(pipeline_id);
        if self.elsewhere.is_some() {
            CommitControlPort::read(self, &path, timeout)?;
            Ok(())
        } else {
            // As if found: a missing pointer is for the run's own read to judge.
            self.check_record(&path, true, false, timeout)
        }
    }

    /// The declared place, when `path` is one it holds.
    fn records(&mut self, path: &str) -> Option<&mut Box<dyn CommitControlPort>> {
        self.elsewhere
            .as_mut()
            .filter(|elsewhere| elsewhere.holds(path))
            .map(|elsewhere| &mut elsewhere.declared.records)
    }

    /// The declared place holds no pointer at `path`: refuse when this bucket holds it.
    fn refuse_left_behind(&mut self, path: &str, timeout: Duration) -> Result<(), CommitError> {
        let name = control_object_name(&self.control_root, path);
        if self
            .client
            .read_control(&self.bucket, &name, timeout)?
            .is_none()
        {
            return Ok(());
        }
        let here = format!(
            "{}{}/{}/",
            self.client.location_scheme(),
            self.bucket,
            self.control_root
        );
        if let Some(elsewhere) = self.elsewhere.as_mut()
            && !std::mem::replace(&mut elsewhere.reported, true)
        {
            clyote_core::errln!(
                "{}: this pipeline has control records at {here} and its control block names {}, \
                 which holds none. Remove the control block to go on from those records: no \
                 command moves them. A new pipeline ID starts from the beginning in the new place.",
                clyote_core::commit::CONTROL_MOVED,
                elsewhere.declared.location
            );
        }
        Err(CommitError::ControlMoved)
    }

    /// The same store with its control records under `[<prefix>/]_clyote/`, the destination's own
    /// hidden root.
    #[must_use]
    pub fn in_prefix(mut self, prefix: &str) -> Self {
        self.set_control_prefix(prefix);
        self
    }

    pub fn set_control_prefix(&mut self, prefix: &str) {
        self.control_root = hidden_root(prefix);
    }

    /// The hidden root control records live under.
    pub fn control_root(&self) -> &str {
        &self.control_root
    }

    /// Where the control records are, for messages: the declared place, or the client's scheme,
    /// the bucket and the hidden root.
    pub fn control_location(&self) -> String {
        if let Some(elsewhere) = &self.elsewhere {
            return elsewhere.declared.location.clone();
        }
        format!(
            "{}{}/{}/",
            self.client.location_scheme(),
            self.bucket,
            self.control_root
        )
    }

    /// Land raw files through `sinks`: the store hands them to the record sink of the run.
    #[must_use]
    pub fn with_file_sinks(
        mut self,
        sinks: std::sync::Arc<dyn clyote_core::execution::FileSinkProvider>,
    ) -> Self {
        self.file_sinks = Some(sinks);
        self
    }

    /// Let a run write this store's immutable objects on threads of their own. `open` makes the
    /// client of one of them, with the settings and identity of this store's own client. Without
    /// this, every object is written in turn.
    #[must_use]
    pub fn with_writers(mut self, open: impl Fn() -> Option<C> + Send + Sync + 'static) -> Self
    where
        C: 'static,
    {
        let bucket = self.bucket.clone();
        self.writers = Some(std::sync::Arc::new(move || {
            open().map(|client| {
                Box::new(ObjectStore::new(bucket.clone(), client)) as Box<dyn ObjectPort + Send>
            })
        }));
        self
    }

    /// The bucket this store reads and writes.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// The storage client behind this store, for tests of other adapters that inspect their fake.
    pub fn client(&self) -> &C {
        &self.client
    }

    /// The storage client behind this store, mutably.
    pub fn client_mut(&mut self) -> &mut C {
        &mut self.client
    }
}

impl<C: StorageClient> ObjectStore<C> {
    /// Check the configured bucket's output-object permission without
    /// publishing a probe object.
    pub fn check_write_access(&mut self, timeout: Duration) -> Result<(), ExecutionError> {
        self.client.check_write_access(&self.bucket, timeout)
    }

    /// Read the whole object at `path` in this store's bucket. The client bounds the read by its own
    /// limit, and an object over `max_bytes` fails, as does a missing object.
    pub fn read_object(
        &mut self,
        path: &str,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, ExecutionError> {
        let object = self
            .client
            .read_control(&self.bucket, path, timeout)
            .map_err(|_| ExecutionError::Sink)?
            .ok_or(ExecutionError::Sink)?;
        if object.bytes.len() > max_bytes {
            return Err(ExecutionError::Configuration);
        }
        Ok(object.bytes)
    }

    /// The pipeline's staged objects (under `<prefix>/_clyote/staging/<pipeline>/`) that nothing
    /// references and that were last written before `now - min_age`; with `delete`, each is
    /// deleted at the generation listed (an object rewritten since is kept). One monotonic
    /// budget and the cancellation signal cover the listing, the reference traversal and the
    /// deletions: once either trips, no further call starts, and nothing is deleted unless
    /// every reference check completed. See [`clyote_core::commit::unreferenced_staging`].
    pub fn collect_staging_garbage(
        &mut self,
        pipeline_id: &str,
        prefix: &str,
        now: chrono::DateTime<chrono::Utc>,
        options: &StagingGcOptions<'_>,
    ) -> Result<StagingGarbage, CommitError> {
        self.collect_staging_garbage_counted(pipeline_id, prefix, now, options)
            .map_err(|failure| failure.error)
    }

    /// As [`Self::collect_staging_garbage`]; a failure also carries how many objects the listing
    /// held before it, so a caller can report that number for a collection that failed as a
    /// whole. A failure before the first object, and one the client cannot count, report `0`.
    pub fn collect_staging_garbage_counted(
        &mut self,
        pipeline_id: &str,
        prefix: &str,
        now: chrono::DateTime<chrono::Utc>,
        options: &StagingGcOptions<'_>,
    ) -> Result<StagingGarbage, ListingFailure> {
        if !clyote_core::commit::valid_segment(pipeline_id) {
            return Err(CommitError::InvalidPipelineId.into());
        }
        // The pointer that names what is referenced lies under the same prefix as the staging.
        self.set_control_prefix(prefix);
        let staging = format!(
            "{}/{pipeline_id}/",
            clyote_core::commit::hidden_area::staging_root(prefix)
        );
        let mut history =
            clyote_core::commit::HistoryReadContext::new(options.timeout, options.cancellation);
        history.check()?;
        let call_timeout = history.timeout(options.timeout)?;
        let found = self.client.list_objects_limited_counted(
            &self.bucket,
            &staging,
            options.max_listed_objects,
            call_timeout,
        );
        let before_failure = match &found {
            Ok(objects) => objects.len() as u64,
            Err(failure) => failure.listed_so_far,
        };
        let listed = history
            .complete(found.map_err(|failure| failure.error))
            .map_err(|error| ListingFailure::new(error, before_failure))?;
        let after_listing = |error: CommitError| ListingFailure::new(error, before_failure);
        let mut report = StagingGarbage {
            listed: listed.len() as u64,
            ..StagingGarbage::default()
        };
        let garbage = clyote_core::commit::unreferenced_staging_with_history(
            self,
            pipeline_id,
            &listed,
            now,
            options.min_age,
            options.timeout,
            &mut history,
        )
        .map_err(after_listing)?;
        // A `reset state` may have moved the pipeline since its pointer was read. With no time
        // left nothing is asked, and nothing is deleted below either.
        if options.delete
            && !garbage.is_empty()
            && let Ok(timeout) = history.timeout(options.timeout)
        {
            self.confirm_place(pipeline_id, timeout)
                .map_err(after_listing)?;
        }
        let mut pending = garbage.into_iter();
        while let Some(object) = pending.next() {
            if !options.delete {
                report.found.push(object);
                continue;
            }
            let per_delete = match history.timeout(options.timeout) {
                Ok(timeout) => timeout,
                Err(CommitError::HistoryRead(diagnostic)) => {
                    report.stopped = Some(diagnostic);
                    report.not_attempted.push(object);
                    report.not_attempted.extend(pending);
                    break;
                }
                Err(error) => return Err(after_listing(error)),
            };
            match self.client.delete_generation(
                &self.bucket,
                &object.path,
                object.generation,
                per_delete,
            ) {
                Ok(true) => report.deleted.push(object),
                Ok(false) => report.skipped.push(object),
                Err(_) => report.failed.push(object),
            }
        }
        Ok(report)
    }
}

/// The most of an upload's timeout that the check after a failed upload keeps for itself.
const VERIFY_RESERVE: Duration = Duration::from_secs(10);

impl<C: StorageClient> ObjectPort for ObjectStore<C> {
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn clyote_core::execution::FileSinkProvider>> {
        self.file_sinks.clone()
    }

    fn fork_for_writer(&self) -> Option<Box<dyn ObjectPort + Send>> {
        self.writers.as_ref().and_then(|open| open())
    }

    /// Create the object. An upload whose success response was lost (a timeout after the write,
    /// or the client's retry refused by the create-only precondition) still created it: when
    /// the object now holds exactly these bytes, that is the upload's result.
    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        let started = std::time::Instant::now();
        let (bytes, sha256) = (
            data.len() as u64,
            hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&data)),
        );
        // The upload and the check of whether it landed anyway share the one timeout the caller
        // gave: the check keeps a share of it (ten seconds, at most a quarter), so an upload that
        // uses all its time still leaves the time to check, and nothing runs past the timeout.
        let reserve = VERIFY_RESERVE.min(timeout / 4);
        let upload = timeout.saturating_sub(reserve);
        match self.client.put(
            &self.bucket,
            path,
            data,
            if upload.is_zero() { timeout } else { upload },
        ) {
            Ok(generation) => Ok(generation),
            Err(error) => {
                let Some(remaining) = timeout
                    .checked_sub(started.elapsed())
                    .filter(|remaining| !remaining.is_zero())
                else {
                    return Err(error);
                };
                match self
                    .client
                    .existing_object(&self.bucket, path, bytes, &sha256, remaining)
                {
                    Ok(Some(generation)) if generation > 0 => Ok(generation),
                    _ => Err(error),
                }
            }
        }
    }
}

/// Why a tool that reads an existing pipeline stopped: no commit pointer under the hidden root
/// it was given. Starting the pipeline over there would lose its state, so the tool refuses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PipelineLookup {
    /// No commit pointer for the pipeline under `location`.
    NotFound { location: String },
    /// The control records are in another place than the one looked in.
    Moved,
    /// The control store could not be read.
    Unavailable,
}

/// The diagnostic code of a pipeline that has no commit pointer under the given prefix.
pub const PIPELINE_NOT_FOUND: &str = "pipeline_not_found";

impl std::fmt::Display for PipelineLookup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound { location } => write!(
                f,
                "{PIPELINE_NOT_FOUND}: no commit pointer for this pipeline under {location}; check the destination prefix (the pipeline documents' prefix, or --prefix)"
            ),
            Self::Moved => write!(
                f,
                "{}: the control records of this pipeline are not where the command looks",
                clyote_core::commit::CONTROL_MOVED
            ),
            Self::Unavailable => f.write_str("control_store_unavailable"),
        }
    }
}

impl PipelineLookup {
    /// The code a command ends with when it refuses for this reason.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Moved => clyote_core::commit::CONTROL_MOVED,
            Self::NotFound { .. } | Self::Unavailable => PIPELINE_NOT_FOUND,
        }
    }
}

/// Require that `pipeline_id` has a commit pointer in `control`, whose hidden root `location`
/// names. A read-only or maintenance tool calls it before anything else.
pub fn require_pipeline(
    control: &mut impl CommitControlPort,
    location: &str,
    pipeline_id: &str,
    timeout: Duration,
) -> Result<(), PipelineLookup> {
    match control.read(&clyote_core::commit::pointer_path(pipeline_id), timeout) {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(PipelineLookup::NotFound {
            location: location.to_owned(),
        }),
        Err(CommitError::ControlMoved) => Err(PipelineLookup::Moved),
        Err(_) => Err(PipelineLookup::Unavailable),
    }
}

/// Map logical control paths through the configured layout. Staged and published objects keep
/// their physical names.
impl<C: StorageClient> CommitControlPort for ObjectStore<C> {
    /// The commit pointer of the pipeline under the hidden area of a release under the former name
    /// (`[<prefix>/]<former area>/control/pipelines/<id>/commit-pointer.json`): the one record
    /// every pipeline that ran there has, and one read of one object. The commit protocol asks
    /// only when no marker of this build exists, so a destination this build wrote makes no call.
    fn holds_former_name_store(
        &mut self,
        pipeline_id: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        if let Some(object) = former_pointer_object(&self.control_root, pipeline_id)
            && self
                .client
                .read_control(&self.bucket, &object, timeout)?
                .is_some()
        {
            return Ok(true);
        }
        match self.elsewhere.as_mut() {
            Some(elsewhere) => elsewhere
                .declared
                .records
                .holds_former_name_store(pipeline_id, timeout),
            None => Ok(false),
        }
    }

    fn keeps_records_only(&mut self) {
        self.records_read = None;
    }

    fn recorded_elsewhere(
        &mut self,
        pipeline_id: &str,
        prefix: Option<&str>,
        adopt: bool,
        timeout: Duration,
    ) -> Result<Option<String>, CommitError> {
        self.record_elsewhere(pipeline_id, prefix, adopt, timeout)
    }

    fn records_lost(
        &mut self,
        pipeline_id: &str,
        prefix: Option<&str>,
        adopt: bool,
        timeout: Duration,
    ) -> Result<Option<String>, CommitError> {
        self.lost_records(pipeline_id, prefix, adopt, timeout)
    }

    fn refuse_other_data(
        &mut self,
        pipeline_id: &str,
        prefixes: &[Option<String>],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.refuse_pointer_of_other_data(pipeline_id, prefixes, timeout)
    }

    fn hold_tool_records(
        &mut self,
        pipeline_id: &str,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        if self.elsewhere.is_none() {
            return Ok(());
        }
        // The pointer is read first, so that every refusal of a place comes before a write.
        let path = clyote_core::commit::pointer_path(pipeline_id);
        CommitControlPort::read(self, &path, timeout)?;
        self.mark_tool_records(pipeline_id, timeout)
    }

    fn confirm_place(&mut self, pipeline_id: &str, timeout: Duration) -> Result<(), CommitError> {
        // The pointer was read before anything was found to delete.
        let path = clyote_core::commit::pointer_path(pipeline_id);
        self.check_record(&path, true, true, timeout)
    }

    fn supervise_lease(
        &mut self,
        now: chrono::DateTime<chrono::Utc>,
        timeout: Duration,
    ) -> Result<Duration, CommitError> {
        match self.elsewhere.as_mut() {
            Some(elsewhere) => elsewhere.declared.records.supervise_lease(now, timeout),
            None => Ok(timeout),
        }
    }

    fn lease_remaining(&self, now: chrono::DateTime<chrono::Utc>) -> Option<Duration> {
        self.elsewhere
            .as_ref()
            .and_then(|elsewhere| elsewhere.declared.records.lease_remaining(now))
    }

    fn control_read_limit(&self) -> usize {
        match &self.elsewhere {
            Some(elsewhere) => elsewhere.declared.records.control_read_limit(),
            None => self.client.control_read_limit(),
        }
    }

    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if let Some(records) = self.records(path) {
            let mut found = records.read(path, timeout)?;
            if clyote_core::commit::is_pointer_path(path) {
                if found.is_none()
                    && self.says_committed(path, timeout)?
                    && let Some(records) = self.records(path)
                {
                    // Read again: a first run may have written both between the two reads.
                    found = records.read(path, timeout)?;
                }
                self.check_record(path, found.is_some(), false, timeout)?;
                if found.is_some() {
                    self.refuse_unrecorded(path, timeout)?;
                } else if !self.left_the_destination(path, timeout)? {
                    self.refuse_left_behind(path, timeout)?;
                }
            }
            return Ok(found);
        }
        let found = self.client.read_control(
            &self.bucket,
            &control_object_name(&self.control_root, path),
            timeout,
        )?;
        self.check_record(path, found.is_some(), false, timeout)?;
        Ok(found)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        if self.records(path).is_some() {
            self.record_place(path, timeout)?;
        }
        if let Some(records) = self.records(path) {
            let generation = records.create_immutable(path, bytes, timeout)?;
            self.mark_committed(path, timeout);
            return Ok(generation);
        }
        self.client
            .put(
                &self.bucket,
                &control_object_name(&self.control_root, path),
                bytes,
                timeout,
            )
            .map_err(|_| CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        if expected_generation.is_none() && self.records(path).is_some() {
            self.record_place(path, timeout)?;
        }
        if let Some(records) = self.records(path) {
            let result = records.compare_and_swap(path, expected_generation, bytes, timeout)?;
            if matches!(result, CasResult::Written { .. }) {
                self.mark_committed(path, timeout);
            }
            return Ok(result);
        }
        self.client.compare_exchange_control(
            &self.bucket,
            &control_object_name(&self.control_root, path),
            expected_generation,
            bytes,
            timeout,
        )
    }

    fn collects_objects(&self) -> bool {
        self.elsewhere
            .as_ref()
            .is_none_or(|elsewhere| elsewhere.declared.records.collects_objects())
    }

    /// A logical control prefix lists the hidden objects and answers with logical paths again.
    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<clyote_core::commit::ListedObject>, CommitError> {
        if let Some(records) = self.records(prefix) {
            return records.list_objects(prefix, max_objects, timeout);
        }
        let name = control_object_name(&self.control_root, prefix);
        let mut listed =
            self.client
                .list_sized_objects(&self.bucket, &name, max_objects, timeout)?;
        if name != prefix {
            for object in &mut listed {
                object.path = logical_control_path(&self.control_root, &object.path)
                    .ok_or(CommitError::StoreFailure)?
                    .to_owned();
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
        if let Some(records) = self.records(path) {
            return records.delete_object_generation(path, generation, timeout);
        }
        self.client.delete_generation(
            &self.bucket,
            &control_object_name(&self.control_root, path),
            generation,
            timeout,
        )
    }

    fn verify_output(
        &mut self,
        object: &clyote_core::commit::ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        if let Some(records) = self.records(&object.path) {
            return records.verify_output(object, timeout);
        }
        self.client
            .verify_output_control(&self.bucket, &named(&self.control_root, object), timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.client.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[clyote_core::commit::ObjectRef],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        let started = std::time::Instant::now();
        let mut here = Vec::new();
        for object in objects {
            let remaining = timeout.saturating_sub(started.elapsed());
            match self.records(&object.path) {
                Some(records) => records.verify_output(object, remaining)?,
                None => here.push(named(&self.control_root, object)),
            }
        }
        if here.is_empty() {
            return Ok(());
        }
        let remaining = timeout.saturating_sub(started.elapsed());
        self.client
            .verify_outputs_control(&self.bucket, &here, remaining)
    }

    fn read_output(
        &mut self,
        object: &clyote_core::commit::ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        if let Some(records) = self.records(&object.path) {
            return records.read_output(object, max_bytes, timeout);
        }
        self.client.read_output_control(
            &self.bucket,
            &named(&self.control_root, object),
            max_bytes,
            timeout,
        )
    }
}

/// The reference with its object name: a control record's path moves under the hidden area's
/// `control/` directory.
fn named(root: &str, object: &clyote_core::commit::ObjectRef) -> clyote_core::commit::ObjectRef {
    clyote_core::commit::ObjectRef {
        path: control_object_name(root, &object.path).into_owned(),
        ..object.clone()
    }
}

/// A bucket of objects that other writers put there, read by a source family: its listing, with
/// generations and update times, and exact generations of its objects.
impl<C: StorageClient> clyote_core::sources::SourceObjectStore for ObjectStore<C> {
    fn list(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<clyote_core::commit::StagedListing>, CommitError> {
        self.client
            .list_objects_limited(&self.bucket, prefix, max_objects, timeout)
    }

    fn read_generation(
        &mut self,
        name: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        self.client
            .read_generation(&self.bucket, name, generation, max_bytes, timeout)
    }
}
