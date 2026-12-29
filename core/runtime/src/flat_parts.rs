//! Publication following a checkpoint or final commit of a GCS or local destination with
//! `layout: flat_parts`: the committed objects of each selected stream are copied, inside the
//! bucket or into the local directory, to `<prefix>/data/<pipeline>/<stream>/`, where a plain
//! external table or any other tool reads them (see `clyote_object_store::flat_parts`). The table
//! of a stage lies beside them, in `<prefix>/data/<pipeline>/<table>/` of the stage's Pipeline
//! (see `clyote_object_store::flat_parts::stage_table`).
//!
//! The publication follows the commit and never changes the run's outcome. A publication that
//! fails, or a process that dies between the commit and the publication, leaves the stream pending;
//! the next run of the pipeline, idle or not, finishes it under the same names, and so does
//! `clyote ops publish files`.
use clyote_core::ValidatedConfiguration;
use clyote_core::commit::{CommitControlPort, RunManifest, TerminalStatus};
use clyote_core::product::env::crash_point;
use clyote_core::raw_names::{RawFolderClaim, StageHome};
use clyote_object_store::flat_parts::stage_table::{TableRun, place_stage_table};
use clyote_object_store::flat_parts::{
    Area, EmptyPart, FlatPartsOutcome, FlatPartsTarget, FlatStream, NAME_TAKEN,
    PublishedObjectPort, StreamPublication, declares_empty_part, declares_flat_parts,
    flat_parts_pending, place_in_data_folder, publish_flat_parts, published_prefix,
    published_table,
};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::budget::AfterRunBudget;

/// The longest one storage call of the publication may take. The publication's own budget (the
/// time its run leaves, or the checkpoint's) shortens it further.
const TIMEOUT: Duration = Duration::from_secs(120);
/// The reason a publication names when its budget ran out before it started.
pub use crate::budget::BUDGET_EXHAUSTED;
/// The test-only variable that makes a run stop dead at a named point, as a crash does.
pub const ABORT_ENV: &str = clyote_core::product::env::TEST_ABORT_AT;
/// The point after a run's first staged upload, before its commit.
pub const ABORT_AFTER_UPLOAD: &str = "after_upload";
/// The point after a run's commit, before its flat parts publication.
pub const ABORT_BEFORE_PUBLICATION: &str = "before_flat_parts";
/// The test-only variable that makes a run wait for good at a named point, so a test can kill it
/// there with a signal. `after_upload:N` waits after the Nth staged part of the process.
pub const HOLD_ENV: &str = clyote_core::product::env::TEST_HOLD_AT;
const HOLD_AFTER_UPLOAD_PREFIX: &str = "after_upload:";
/// The WARNING line a held process prints once, so a test knows the point was reached.
pub const HOLD_MESSAGE: &str = "clyote_test_hold";

/// Stop the process at `point` when [`ABORT_ENV`] names it. Test only: a crash that no handler
/// sees, so what the run left behind is what a killed instance leaves. A release build reads no
/// variable here (see `crash_point`).
pub fn abort_at(point: &str) {
    if crash_point(ABORT_ENV).is_some_and(|value| value == point) {
        eprintln!(
            "{}",
            serde_json::json!({"severity":"WARNING","message":"clyote_test_abort","point":point})
        );
        std::process::abort();
    }
}

/// Wait for good at `point`, after one WARNING line on stderr. Test only: the process neither
/// commits nor exits, so a test can kill it with a signal at exactly this point.
fn hold_at(point: &str) -> ! {
    eprintln!(
        "{}",
        serde_json::json!({"severity":"WARNING","message":HOLD_MESSAGE,"point":point})
    );
    loop {
        std::thread::park();
    }
}

/// The staged part after which [`HOLD_ENV`] makes the process wait: the `N` of `after_upload:N`.
fn hold_after_upload() -> Option<u64> {
    let value = crash_point(HOLD_ENV)?;
    let count = value
        .strip_prefix(HOLD_AFTER_UPLOAD_PREFIX)?
        .parse::<u64>()
        .ok()?;
    (count > 0).then_some(count)
}

/// The run's object port, which stops the process after the first upload when the test variable
/// names [`ABORT_AFTER_UPLOAD`], and holds it after the Nth staged part when [`HOLD_ENV`] names
/// `after_upload:N`. The variables are read once, when the port is made.
pub struct AbortAfterUpload<O> {
    inner: O,
    armed: bool,
    hold_after: Option<u64>,
}

/// The staged parts of this process so far. A streaming `clyote run` makes one port for each
/// micro-batch it commits, so the count belongs to the process and not to the port.
static STAGED_PARTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl<O> AbortAfterUpload<O> {
    pub fn new(inner: O) -> Self {
        Self {
            inner,
            armed: crash_point(ABORT_ENV).is_some_and(|value| value == ABORT_AFTER_UPLOAD),
            hold_after: hold_after_upload(),
        }
    }
}

impl<O: clyote_core::execution::ObjectPort> clyote_core::execution::ObjectPort
    for AbortAfterUpload<O>
{
    fn marker(
        &mut self,
        path: &str,
        op: clyote_core::raw_names::MarkerOp<'_>,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, clyote_core::execution::ExecutionError> {
        self.inner.marker(path, op, timeout)
    }

    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, clyote_core::execution::ExecutionError> {
        let generation = self.inner.put(path, bytes, timeout)?;
        if self.armed {
            abort_at(ABORT_AFTER_UPLOAD);
        }
        if let Some(hold_after) = self.hold_after
            && path.contains("staging/")
        {
            let staged = STAGED_PARTS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            if staged == hold_after {
                hold_at(&format!("{HOLD_AFTER_UPLOAD_PREFIX}{hold_after}"));
            }
        }
        Ok(generation)
    }

    /// The wrapped store's raw-file sinks: the wrapper changes nothing but the crash point.
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn clyote_core::execution::FileSinkProvider>> {
        self.inner.file_sinks()
    }

    /// The wrapped store's writer, with the same crash point: a run that writes parts at once
    /// stops after an upload as one that writes them in turn does.
    fn fork_for_writer(&self) -> Option<Box<dyn clyote_core::execution::ObjectPort + Send>> {
        let inner = Forked(self.inner.fork_for_writer()?);
        Some(Box::new(AbortAfterUpload {
            inner,
            armed: self.armed,
            hold_after: self.hold_after,
        }))
    }
}

/// A writer handle of the wrapped store, as a store of its own.
struct Forked(Box<dyn clyote_core::execution::ObjectPort + Send>);

impl clyote_core::execution::ObjectPort for Forked {
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, clyote_core::execution::ExecutionError> {
        self.0.put(path, bytes, timeout)
    }
}

/// Whether the run's destination asks for flat parts.
pub fn declares(loaded: &ValidatedConfiguration) -> bool {
    clyote_core::destinations::destination_document(&loaded.destination_bytes)
        .is_some_and(|destination| declares_flat_parts(&destination))
}

/// Whether the destination document itself says `layout: flat_parts`.
pub fn spells_flat_parts(loaded: &ValidatedConfiguration) -> bool {
    clyote_core::destinations::destination_document(&loaded.destination_bytes)
        .is_some_and(|destination| destination["layout"] == "flat_parts")
}

/// Say once in a process that `layout: staging` no longer keeps the tables out of the data folders.
pub fn notice_of_staging(loaded: &ValidatedConfiguration) {
    static SAID: std::sync::Once = std::sync::Once::new();
    let staging = declares(loaded)
        && clyote_core::destinations::destination_document(&loaded.destination_bytes)
            .is_some_and(|destination| destination["layout"] == "staging");
    if staging {
        SAID.call_once(|| {
            clyote_core::errln!(
                "notice: layout: staging is no longer applied: the committed tables are also written \
                 to data/. Remove the key."
            );
        });
    }
}

/// The selected streams of the run, each with its key, raw name and optional zero-row Parquet part.
pub fn selected_streams(
    loaded: &ValidatedConfiguration,
) -> Result<Vec<FlatStream>, clyote_core::execution::ExecutionError> {
    let empty_part_enabled =
        clyote_core::destinations::destination_document(&loaded.destination_bytes)
            .is_some_and(|destination| declares_empty_part(&destination));
    let destination = loaded.plan.destination();
    loaded
        .selected_raw_streams()
        .into_iter()
        .map(|(source_index, key, dir)| {
            let empty_part = if empty_part_enabled {
                let destination =
                    destination.ok_or(clyote_core::execution::ExecutionError::Configuration)?;
                let bytes = clyote_formats::encode_empty_parquet(
                    destination.schema_of(source_index),
                    destination.compression,
                    &loaded.pipeline_id,
                    source_index,
                )?;
                Some(EmptyPart {
                    partitioned: destination.date_partitioning_of(source_index).is_some(),
                    bytes,
                })
            } else {
                None
            };
            Ok(FlatStream {
                key,
                dir,
                empty_part,
                home: None,
            })
        })
        .collect()
}

/// What the publication after a run did.
#[derive(Debug, Default)]
pub struct AfterCommit {
    /// Streams whose published prefix changed.
    pub published: usize,
    /// One event per stream left pending, for the caller to log.
    pub pending_events: Vec<serde_json::Value>,
    /// The address of each stream's table, by stream key.
    pub folders: std::collections::BTreeMap<String, String>,
}

impl AfterCommit {
    fn pending(run_id: &str, reason: &str) -> Self {
        Self {
            pending_events: vec![pending_event(run_id, None, reason)],
            ..Self::default()
        }
    }

    pub(crate) fn emit_pending_events(self) {
        for event in self.pending_events {
            crate::log::emit(&event);
        }
    }
}

/// The event a stream left pending logs. It names the reason class, no value.
pub fn pending_event(run_id: &str, stream: Option<&str>, reason: &str) -> serde_json::Value {
    serde_json::json!({
        "severity": "WARNING",
        "message": "clyote_flat_parts_publication_pending",
        "run_id": run_id,
        "stream": stream,
        "reason": reason,
    })
}

/// Whether the run's destination is a local directory.
fn is_local(loaded: &ValidatedConfiguration) -> bool {
    #[cfg(feature = "localfs")]
    let local = loaded.destination_type == clyote_local::LOCAL_DESTINATION_TYPE;
    #[cfg(not(feature = "localfs"))]
    let local = {
        let _ = loaded;
        false
    };
    local
}

/// The directory a local destination's tables and landed files lie in: the root of a destination
/// without a `path`, else its `path`. `None` for any other destination.
#[cfg(feature = "localfs")]
pub(crate) fn local_base(loaded: &ValidatedConfiguration) -> Option<PathBuf> {
    let destination = loaded.plan.destination().filter(|_| is_local(loaded))?;
    let root = data_root(loaded);
    Some(root.unwrap_or_else(|| PathBuf::from(&destination.bucket)))
}

/// The root of a local destination without a `path`, which holds `control/` and `data/`.
#[cfg(feature = "localfs")]
pub fn data_root(loaded: &ValidatedConfiguration) -> Option<PathBuf> {
    clyote_core::destinations::destination_document(&loaded.destination_bytes)?
        .get(clyote_local::DATA_ROOT_FIELD)
        .and_then(serde_json::Value::as_str)
        .map(PathBuf::from)
}

/// Where a person finds the tables of a local destination without a `path`:
/// `<root>/[<prefix>/]data/<pipeline>`. `None` for any other destination and for
/// `layout: staging`.
#[cfg(feature = "localfs")]
pub fn tables_folder(loaded: &ValidatedConfiguration) -> Option<PathBuf> {
    let root = data_root(loaded).filter(|_| declares(loaded))?;
    let prefix = &loaded.plan.destination()?.prefix;
    let folder_of = |name: &str| {
        let table = published_prefix(prefix, Area::Data, name, "_");
        root.join(table).parent().map(std::path::Path::to_path_buf)
    };
    // Tables published under the Pipeline's id before stay there.
    let own = folder_of(&loaded.raw_path())?;
    match loaded.new_data_folder() {
        Some(folder) if !crate::result::holds_tables(&own) => folder_of(folder),
        _ => Some(own),
    }
}

/// What the address of a published folder starts with: `gs://bucket/` and the like.
fn uri_root(loaded: &ValidatedConfiguration) -> String {
    loaded
        .plan
        .destination()
        .and_then(|destination| {
            clyote_core::destinations::object_uri(&loaded.destination_type, &destination.bucket, "")
        })
        .unwrap_or_default()
}

/// The address of the table `dir` of the folder `folder`, as a person finds it.
pub(crate) fn table_address(loaded: &ValidatedConfiguration, folder: &str, dir: &str) -> String {
    let prefix = loaded
        .plan
        .destination()
        .map_or("", |destination| destination.prefix.as_str());
    let table = published_prefix(prefix, Area::Data, folder, dir);
    #[cfg(feature = "localfs")]
    if let Some(base) = local_base(loaded) {
        return base.join(table).display().to_string();
    }
    format!("{}{table}", uri_root(loaded))
}

/// Where a person finds the table of the stream `key`, which the run `pipeline_id` of `loaded`
/// committed; `None` when no data folder holds it.
pub fn published_address<C: CommitControlPort + ?Sized>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    pipeline_id: &str,
    key: &str,
    timeout: Duration,
) -> Option<String> {
    let dir = loaded.raw_names().remove(key).unwrap_or_else(|| {
        let (namespace, name): (Option<String>, String) =
            serde_json::from_str(key).unwrap_or_default();
        clyote_core::raw_names::default_raw_name(namespace.as_deref(), &name)
    });
    let stream = FlatStream {
        key: key.to_owned(),
        dir,
        empty_part: None,
        home: None,
    };
    let prefix = loaded
        .plan
        .destination()
        .map_or("", |destination| destination.prefix.as_str());
    let table = published_table(
        control,
        pipeline_id,
        &stream,
        prefix,
        &loaded.raw_path(),
        timeout,
    )?;
    #[cfg(feature = "localfs")]
    if let Some(base) = local_base(loaded) {
        return Some(base.join(table).display().to_string());
    }
    Some(format!("{}{table}", uri_root(loaded)))
}

/// The address of the owner marker of the folder `folder`: the object `marker` of the delivery
/// bucket, or on this machine the folder that holds `.owner.json`.
pub(crate) fn marker_address(
    loaded: &ValidatedConfiguration,
    folder: &str,
    marker: &str,
) -> String {
    #[cfg(feature = "localfs")]
    if let (Some(base), Some(destination)) = (local_base(loaded), loaded.plan.destination()) {
        let table = published_prefix(&destination.prefix, Area::Data, folder, "_");
        let parent = base.join(table);
        return format!(
            "the .owner.json files under {}",
            parent.parent().unwrap_or(parent.as_path()).display()
        );
    }
    #[cfg(not(feature = "localfs"))]
    let _ = folder;
    format!("{}{marker}", uri_root(loaded))
}

/// Where the landed files of the Pipeline lie, by the records in `control`: what collects them
/// lists there.
pub fn landed_files_folder(
    control: &mut impl CommitControlPort,
    loaded: &ValidatedConfiguration,
) -> String {
    clyote_object_store::flat_parts::files_folder(
        control,
        &loaded.pipeline_id,
        &loaded.raw_names(),
        &loaded.files_base(),
        TIMEOUT,
    )
}

/// The store the publication copies in: the destination's bucket, or the folders of a local
/// destination.
pub type Data = Box<dyn PublishedObjectPort>;

/// How the store of a destination that brings its own client is opened, from its document and the
/// name of its bucket or container.
pub type DataStoreOpener = fn(&[u8], &str) -> Result<Data, &'static str>;

static DATA_STORES: std::sync::RwLock<Vec<(&'static str, DataStoreOpener)>> =
    std::sync::RwLock::new(Vec::new());

/// Say how the publication opens the store of `destination_type`. The first registration stays.
pub fn register_data_store(destination_type: &'static str, open: DataStoreOpener) {
    let mut stores = DATA_STORES
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if stores.iter().all(|(found, _)| *found != destination_type) {
        stores.push((destination_type, open));
    }
}

/// Opens the [`Data`] of `loaded` when called.
fn opener(loaded: &ValidatedConfiguration) -> impl FnMut() -> Result<Data, &'static str> + 'static {
    let destination_type = loaded.destination_type.clone();
    let bucket = loaded
        .plan
        .destination()
        .map(|destination| destination.bucket.clone())
        .unwrap_or_default();
    #[cfg(feature = "localfs")]
    let base = local_base(loaded);
    let registered = DATA_STORES
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .find(|(found, _)| *found == destination_type)
        .map(|(_, open)| (*open, loaded.destination_bytes.clone()));
    move || match destination_type.as_str() {
        #[cfg(feature = "gcs")]
        clyote_gcs::GCS_DESTINATION_TYPE => crate::composition::gcs_client().map(|client| {
            Box::new(clyote_gcs::GcsObjectStore::new(bucket.clone(), client)) as Data
        }),
        #[cfg(feature = "localfs")]
        clyote_local::LOCAL_DESTINATION_TYPE => base
            .as_ref()
            .and_then(|base| {
                clyote_local::LocalPublished::open(std::path::Path::new(&bucket), base).ok()
            })
            .map(|data| Box::new(data) as Data)
            .ok_or("storage_failed"),
        _ => match &registered {
            Some((open, document)) => open(document, &bucket),
            None => Err("configuration_invalid"),
        },
    }
}

/// What to do about [`NAME_TAKEN`], which no later run gets past by itself.
pub(crate) const IN_THE_WAY: &str = "the folder of the stream holds files that no record covers; check that no other Pipeline writes \
     there, then move it away and run again";

/// What a person does about a folder another Pipeline owns: no later run gets past it.
pub(crate) const OWNED_ELSEWHERE: &str = "another Pipeline owns the folder, and no later run \
     changes that: give one of the two another source.alias or path";

/// The line a stream's outcome prints, naming the folder of its files.
/// Nothing is said when nothing changed.
fn folder_line(publication: &StreamPublication, folder: &str) -> Option<String> {
    match &publication.outcome {
        Ok(FlatPartsOutcome::Published {
            copied, retired, ..
        }) => Some(format!(
            "table {folder}: files added {copied}, removed {retired}"
        )),
        Ok(FlatPartsOutcome::AlreadyPublished) => None,
        Ok(FlatPartsOutcome::Stale) => Some(format!("table {folder}: a newer publication owns it")),
        // No later run gets past a file that is in the way: say what does.
        Err(reason) if *reason == NAME_TAKEN => Some(format!(
            "table {folder}: not up to date ({reason}): {IN_THE_WAY}"
        )),
        Err(reason) if *reason == clyote_core::raw_names::RAW_FOLDER_OWNED => Some(format!(
            "table {folder}: not up to date ({reason}): {OWNED_ELSEWHERE}"
        )),
        Err(reason) => Some(format!(
            "table {folder}: not up to date ({reason}); the next run of the pipeline finishes it"
        )),
    }
}

/// Say what became of one table: a line for a person at a terminal, else an event.
fn say_folder(publication: &StreamPublication, folder: &str) {
    let Some(line) = folder_line(publication, folder) else {
        return;
    };
    let severity = if publication.outcome.is_ok() {
        "INFO"
    } else {
        "WARNING"
    };
    if crate::view::for_people() {
        // The files of a sample are its own: a person reads its rows.
        if publication.outcome.is_ok() && crate::samples::in_area(Path::new(folder)) {
            return;
        }
        let shown = clyote_core::home::shown(std::path::Path::new(folder));
        if crate::log::enabled(severity)
            && let Some(line) = folder_line(publication, &shown)
        {
            clyote_core::errln!("{line}");
        }
    } else {
        crate::log::emit(&serde_json::json!({
            "severity": severity,
            "message": clyote_core::product::event::TABLE_FOLDER,
            "stream": publication.stream,
            "object": folder,
            "warning": line,
        }));
    }
}

/// Opens a flat-parts publisher for a checkpointed object run. Reuse the data client across
/// checkpoints, and use the run's control store so split control/data buckets keep their scope.
pub fn checkpoint_publication<D: PublishedObjectPort + 'static>(
    loaded: &ValidatedConfiguration,
    run_id: &str,
    mut open_data: impl FnMut() -> Result<D, &'static str> + 'static,
) -> Option<crate::progress::CheckpointPublication> {
    if loaded.commit_granularity != clyote_core::CommitGranularity::Window || !declares(loaded) {
        return None;
    }
    let destination = loaded.plan.destination()?;
    let prefix = destination.prefix.clone();
    let raw_path = loaded.raw_path();
    let pipeline_id = loaded.pipeline_id.clone();
    let home = loaded.table_home.clone();
    let folder = loaded.new_data_folder().map(str::to_owned);
    let uri_root = uri_root(loaded);
    let run_id = run_id.to_owned();
    let streams = selected_streams(loaded);
    #[cfg(feature = "localfs")]
    let base = local_base(loaded);
    #[cfg(not(feature = "localfs"))]
    let base: Option<PathBuf> = None;
    let records = control_directory(loaded);
    let mut data = None;
    Some(Box::new(move |control, budget| {
        let deadline = Instant::now() + budget.min(TIMEOUT);
        let Ok(streams) = &streams else {
            AfterCommit::pending(&run_id, "configuration_invalid").emit_pending_events();
            return;
        };
        if data.is_none() {
            match open_data() {
                Ok(opened) => data = Some(opened),
                Err(reason) => {
                    AfterCommit::pending(&run_id, reason).emit_pending_events();
                    return;
                }
            }
        }
        let Some(data) = &mut data else { return };
        let target = FlatPartsTarget {
            pipeline_id: &pipeline_id,
            prefix: &prefix,
            raw_path: &raw_path,
            streams,
        };
        let budget = AfterRunBudget::until(deadline);
        publish_view(
            &mut budget.bound(control),
            &mut budget.bound(data),
            target,
            home.as_ref(),
            folder.as_deref(),
            base.as_deref(),
            records.as_deref(),
            &uri_root,
            &run_id,
        )
        .emit_pending_events();
    }))
}

pub(crate) fn destination_checkpoint_publication(
    loaded: &ValidatedConfiguration,
    run_id: &str,
) -> Option<crate::progress::CheckpointPublication> {
    checkpoint_publication(loaded, run_id, opener(loaded))
}

/// Publish after a run. An idle run with run-level commits to a bucket first checks the
/// publication record for every stream; a local one, whose check costs nothing, always reads the
/// view. Checkpointed runs check the view because a single run may commit several times. Opens
/// the destination's store for the copies.
pub fn publish_after_run<C: CommitControlPort>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
) -> AfterCommit {
    publish_after_run_within(
        control,
        loaded,
        manifest,
        run_id,
        AfterRunBudget::unbounded(),
    )
}

/// [`publish_after_run`] that ends by `budget`: every storage call is clamped to what is left,
/// and a publication that gets no budget makes no storage call and is pending.
pub fn publish_after_run_within<C: CommitControlPort>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
    budget: AfterRunBudget,
) -> AfterCommit {
    if manifest.status != TerminalStatus::Succeeded || !declares(loaded) {
        return AfterCommit::default();
    }
    if budget.is_exhausted() {
        return AfterCommit::pending(run_id, BUDGET_EXHAUSTED);
    }
    match opener(loaded)() {
        Ok(mut data) => {
            publish_after_run_with_budget(control, &mut data, loaded, manifest, run_id, budget)
        }
        Err(reason) => AfterCommit::pending(run_id, reason),
    }
}

/// [`publish_after_run`] over the given data store (tests pass an in-memory one).
pub fn publish_after_run_with<C: CommitControlPort, D: PublishedObjectPort>(
    control: &mut C,
    data: &mut D,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
) -> AfterCommit {
    publish_after_run_with_budget(
        control,
        data,
        loaded,
        manifest,
        run_id,
        AfterRunBudget::unbounded(),
    )
}

/// [`publish_after_run_with`] that ends by `budget`.
pub fn publish_after_run_with_budget<C: CommitControlPort, D: PublishedObjectPort>(
    control: &mut C,
    data: &mut D,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
    budget: AfterRunBudget,
) -> AfterCommit {
    if manifest.status != TerminalStatus::Succeeded || !declares(loaded) {
        return AfterCommit::default();
    }
    let Some(destination) = loaded.plan.destination() else {
        return AfterCommit::default();
    };
    if budget.is_exhausted() {
        return AfterCommit::pending(run_id, BUDGET_EXHAUSTED);
    }
    let streams = match selected_streams(loaded) {
        Ok(streams) => streams,
        Err(_) => return AfterCommit::pending(run_id, "configuration_invalid"),
    };
    let raw_path = loaded.raw_path();
    let target = FlatPartsTarget {
        pipeline_id: &loaded.pipeline_id,
        prefix: &destination.prefix,
        raw_path: &raw_path,
        streams: &streams,
    };
    let mut control = budget.bound(control);
    let mut data = budget.bound(data);
    // A completed publication record can name this run even if a later checkpoint copy failed.
    // A local view is read on every run, so that rows a maintenance command rewrites without a new
    // run reach the folders too.
    if !is_local(loaded)
        && loaded.commit_granularity != clyote_core::CommitGranularity::Window
        && let Some(idle) = &manifest.idle
        && !flat_parts_pending(
            &mut control,
            target,
            idle.newest_committed_run.as_deref(),
            TIMEOUT,
        )
    {
        return AfterCommit::default();
    }
    abort_at(ABORT_BEFORE_PUBLICATION);
    #[cfg(feature = "localfs")]
    let base = local_base(loaded);
    #[cfg(not(feature = "localfs"))]
    let base: Option<PathBuf> = None;
    publish_view(
        &mut control,
        &mut data,
        target,
        loaded.table_home.as_ref(),
        loaded.new_data_folder(),
        base.as_deref(),
        control_directory(loaded).as_deref(),
        &uri_root(loaded),
        run_id,
    )
}

/// Claims a folder of this machine, where Pipelines that each keep their own control state
/// meet. `base` is `None` for a destination that has no folders of its own.
fn disk_claim<'a>(
    base: Option<&'a std::path::Path>,
    prefix: &'a str,
    control: Option<&'a std::path::Path>,
) -> impl FnMut(&str, &str, &std::collections::BTreeMap<String, String>) -> Result<(), RawFolderClaim> + 'a
{
    move |pipeline_id, folder, names| {
        #[cfg(feature = "localfs")]
        if let Some(base) = base {
            return clyote_local::claim_data_folders(
                base,
                prefix,
                pipeline_id,
                folder,
                names,
                control,
            )
            .map(|_| ());
        }
        #[cfg(not(feature = "localfs"))]
        let _ = (base, prefix, control, pipeline_id, folder, names);
        Ok(())
    }
}

/// The directory of the control records of a Pipeline, when they are on this machine: the
/// directory of a local destination without a `control` block.
pub(crate) fn control_directory(loaded: &ValidatedConfiguration) -> Option<PathBuf> {
    let destination = loaded.plan.destination().filter(|_| is_local(loaded))?;
    let elsewhere = clyote_core::destinations::destination_document(&loaded.destination_bytes)
        .is_some_and(|document| document.get("control").is_some());
    (!elsewhere).then(|| PathBuf::from(&destination.bucket))
}

/// Set the folder of each stream of `target` that is the table of a stage (`home`), claiming it at
/// its first publication.
fn place_tables(
    control: &mut impl CommitControlPort,
    data: &mut impl PublishedObjectPort,
    target: FlatPartsTarget<'_>,
    home: Option<&StageHome>,
    base: Option<&std::path::Path>,
    records: Option<&std::path::Path>,
) -> Result<Vec<FlatStream>, &'static str> {
    let mut streams = target.streams.to_vec();
    let Some(home) = home else {
        return Ok(streams);
    };
    let run = TableRun {
        pipeline_id: target.pipeline_id,
        prefix: target.prefix,
        raw_path: target.raw_path,
    };
    let mut claim = disk_claim(base, target.prefix, records);
    for stream in &mut streams {
        place_stage_table(control, data, run, stream, home, &mut claim, TIMEOUT)?;
    }
    Ok(streams)
}

/// Publish `target` and say what became of each stream; `home` places a stage's table and `base`
/// is the directory of a local destination's folders.
#[allow(clippy::too_many_arguments)]
fn publish_view(
    control: &mut impl CommitControlPort,
    data: &mut impl PublishedObjectPort,
    target: FlatPartsTarget<'_>,
    home: Option<&StageHome>,
    folder: Option<&str>,
    base: Option<&std::path::Path>,
    records: Option<&std::path::Path>,
    uri_root: &str,
    run_id: &str,
) -> AfterCommit {
    let placed = match folder.filter(|_| home.is_none()) {
        Some(folder) => place_in_data_folder(
            control,
            data,
            target,
            folder,
            &mut disk_claim(base, target.prefix, records),
            TIMEOUT,
        )
        .map_err(|error| clyote_core::commit::safe_commit_error(&error)),
        None => place_tables(control, data, target, home, base, records),
    };
    let streams = match placed {
        Ok(streams) => streams,
        Err(reason) => return AfterCommit::pending(run_id, reason),
    };
    let target = FlatPartsTarget {
        streams: &streams,
        ..target
    };
    match publish_flat_parts(control, data, target, TIMEOUT) {
        Ok(publications) => {
            let mut folders = std::collections::BTreeMap::new();
            for (publication, stream) in publications.iter().zip(target.streams) {
                let below = publication.folder.clone().unwrap_or_else(|| {
                    published_prefix(
                        target.prefix,
                        Area::Data,
                        stream.home.as_deref().unwrap_or(target.raw_path),
                        &stream.dir,
                    )
                });
                let folder = match base {
                    Some(base) => base.join(&below).display().to_string(),
                    None => format!("{uri_root}{below}"),
                };
                say_folder(publication, &folder);
                folders.insert(publication.stream.clone(), folder);
            }
            AfterCommit {
                published: publications
                    .iter()
                    .filter(|publication| {
                        matches!(publication.outcome, Ok(FlatPartsOutcome::Published { .. }))
                    })
                    .count(),
                pending_events: publications
                    .iter()
                    .filter_map(|publication| {
                        let reason = match &publication.outcome {
                            Err(reason) => *reason,
                            // A newer publisher may have reserved the names but still be copying.
                            Ok(FlatPartsOutcome::Stale) => "superseded_publication",
                            _ => return None,
                        };
                        Some(pending_event(run_id, Some(&publication.stream), reason))
                    })
                    .collect(),
                folders,
            }
        }
        Err(error) => AfterCommit {
            pending_events: vec![pending_event(
                run_id,
                None,
                clyote_core::commit::safe_commit_error(&error),
            )],
            ..AfterCommit::default()
        },
    }
}
