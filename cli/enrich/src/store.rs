//! The store a run keeps its state in: the destination's own bucket or directory.
//!
//! One store holds the commit protocol's control records (pointers, manifests, leases), the data
//! objects of each output table, and what `clyote enrich` keeps beside them: the result cache and the taxonomy
//! locks. `clyote enrich`'s own records lie in the destination's control area,
//! `[<prefix>/]_clyote/control/enrich/`, as the layout rules name control records, so a reader
//! pointed at the published data (`data/`, or `raw/`) never meets them.
//!
//! - `<hidden>/control/enrich/shared/cache/<operation>/<result_id>.json`: one paid result, written
//!   create-only. The name is the content (see `clyote_enrich::result_id`), not the pipeline, so a new
//!   pipeline over the same input, or a relanded audio file, finds the results already paid for.
//!   Local destinations keep the same logical keys in the durable paid-result directory.
//! - `<hidden>/control/enrich/<pipeline>/taxonomies/<name>/v<N>.lock.json`: the version lock of a taxonomy.
//! - `<hidden>/control/enrich/<pipeline>/stats/dt=<day>/<table>/<operation>/<run_id>.json`: what an
//!   operation did in one committed run, written create-only after the commit (see [`crate::stats`]).
//!
//! With a `control` block, the records are in the place it names, under the same names with the
//! block's `prefix`; the store of the destination takes the logical path `enrich/...` there. The
//! releases before 0.4.2 wrote them beside the data even so. What is not in the declared place is
//! read from there, so that no answer is paid for twice and no limit starts again from zero; it is
//! never moved, only copied when a run uses a cached answer. Before the first record is written to
//! the declared place, the store marks the record of where records are, which those releases then
//! refuse: they would not see what is written there. The large files of a provider's batch job
//! stay in the destination bucket, where the provider reads them ([`crate::batch::blobs`]).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use clyote_core::ValidatedConfiguration;
use clyote_core::commit::hidden_area::{control_object_name, hidden_root, logical_control_path};
use clyote_core::commit::{CommitControlPort, VersionedObject};
use clyote_core::destinations::{
    DestinationStore, StoreAccess, StoreRefusal, StoreRequest, declared_place,
};
use clyote_core::execution::SecretBackend;
use clyote_enrich::{
    CacheError, CacheKey, CachedResult, CreateOutcome, LockStoreError, MAX_CACHED_RESULT_BYTES,
    ResultCache, TaxonomyLockStore,
};
use clyote_runtime::composition;

use crate::local_paid::LocalPaid;

/// How long one read or write of a small object may take.
const STORE_TIMEOUT: Duration = Duration::from_secs(30);
/// The most objects one listing of a day's stats may return. A pipeline writes one per operation
/// and run, so a day over this is a pipeline that should not run that often.
const MAX_LISTED_OBJECTS: usize = 100_000;
/// The scope of the result cache under `enrich/`: shared by every pipeline of the destination.
const CACHE_SCOPE: &str = "shared";
/// The generation of a record read from beside the data, where an earlier release left it: a write
/// over it creates the record in the declared place.
const CARRIED: u64 = u64::MAX;

/// Opens the stores of a destination in this process, through the runtime of its destination type.
pub struct ProcessStores;

impl ProcessStores {
    /// The store of `bucket` (a bucket name, or the directory of a local destination), with its
    /// control records under the destination `prefix`'s hidden root.
    pub fn open(
        loaded: &ValidatedConfiguration,
        bucket: &str,
        prefix: &str,
    ) -> Result<DestinationStore, &'static str> {
        Self::open_document(
            &loaded.destination_type,
            &loaded.destination_bytes,
            bucket,
            prefix,
        )
    }

    /// The store of a destination of `destination_type` whose document is `document`.
    pub fn open_document(
        destination_type: &str,
        document: &[u8],
        bucket: &str,
        prefix: &str,
    ) -> Result<DestinationStore, &'static str> {
        Self::request(
            destination_type,
            document,
            bucket,
            prefix,
            StoreAccess::Create,
        )?
        .ok_or("storage_failed")
    }

    /// The store of a destination for reading only, as `clyote enrich plan` reads the state of a pipeline:
    /// `None` when the destination holds nothing yet (a local directory that does not exist), so
    /// planning creates nothing.
    pub fn open_existing(
        loaded: &ValidatedConfiguration,
        bucket: &str,
        prefix: &str,
    ) -> Result<Option<DestinationStore>, &'static str> {
        Self::request(
            &loaded.destination_type,
            &loaded.destination_bytes,
            bucket,
            prefix,
            StoreAccess::ExistingOnly,
        )
    }

    fn request(
        destination_type: &str,
        document: &[u8],
        bucket: &str,
        prefix: &str,
        access: StoreAccess,
    ) -> Result<Option<DestinationStore>, &'static str> {
        // The ledger of the installation is opened before any pipeline is loaded, so the
        // runtimes are registered here too. Idempotent.
        crate::documents::register();
        let runtime =
            clyote_core::destinations::runtime(destination_type).ok_or("destination_invalid")?;
        let secrets = secret_backend;
        runtime
            .open_store(StoreRequest {
                destination_bytes: document,
                bucket,
                prefix,
                access,
                secrets: &secrets,
            })
            .map_err(|refusal| match refusal {
                StoreRefusal::Unsupported => clyote_core::destinations::OPERATION_UNSUPPORTED,
                StoreRefusal::Failed(code) => code,
            })
    }

    /// The object port of one output run. It writes data objects by their full names and holds no
    /// control record.
    pub fn objects(
        loaded: &ValidatedConfiguration,
        bucket: &str,
    ) -> Box<dyn Fn() -> Result<DestinationStore, &'static str>> {
        let (destination_type, document, bucket) = (
            loaded.destination_type.clone(),
            loaded.destination_bytes.clone(),
            bucket.to_owned(),
        );
        Box::new(move || Self::open_document(&destination_type, &document, &bucket, ""))
    }
}

/// The secret backend a destination's credential is resolved with.
pub(crate) fn secret_backend() -> Result<Box<dyn SecretBackend>, &'static str> {
    composition::secrets()
        .map(|secrets| Box::new(secrets) as Box<dyn SecretBackend>)
        .map_err(|_| "secret_unavailable")
}

/// Notes the destination prefix of the pipeline with the destination's runtime, so the URIs it
/// reports for a run name it.
pub fn remember_prefix(loaded: &ValidatedConfiguration, prefix: &str) {
    if let Some(runtime) = clyote_core::destinations::runtime(&loaded.destination_type) {
        runtime.remember_prefix(&loaded.pipeline_id, prefix);
    }
}

/// The result cache and the taxonomy locks of one destination, over one store.
pub struct ResultStore<C> {
    store: Mutex<C>,
    pub(crate) local_paid: Option<LocalPaid>,
    /// `[<prefix>/]_clyote`, where `clyote enrich`'s records live.
    root: String,
    /// The records are in the place a `control` block names.
    moved: Option<Moved>,
}

/// What a store does beside reading and writing its records in a declared place.
struct Moved {
    /// The stage the store was opened for.
    pipeline: String,
    /// The record beside the data says that records of the stage are in the declared place.
    held: AtomicBool,
    /// A cached result found beside the data is copied to the declared place.
    carries: bool,
}

impl<C: CommitControlPort> ResultStore<C> {
    /// `clyote enrich`'s records of the destination with `prefix`, in `store`.
    pub fn new(store: C, prefix: &str) -> Self {
        Self {
            store: Mutex::new(store),
            local_paid: None,
            root: hidden_root(prefix),
            moved: None,
        }
    }

    /// The same store for the stage `pipeline_id`, whose destination has a `control` block: its
    /// records are in the place the block names.
    #[must_use]
    pub fn in_control_place(mut self, pipeline_id: &str) -> Self {
        self.moved = Some(Moved {
            pipeline: pipeline_id.to_owned(),
            held: AtomicBool::new(false),
            carries: false,
        });
        self
    }

    /// The same store for a command that pays for what it does not find: a cached result it
    /// reads from beside the data is copied to the declared place.
    #[must_use]
    pub fn carrying_over(mut self) -> Self {
        if let Some(moved) = &mut self.moved {
            moved.carries = true;
        }
        self
    }

    /// Say beside the data that records of the stage are in the declared place, once. Every write
    /// does it first; a run also does it before it reads, so that a place it must not use is
    /// refused before anything else.
    ///
    /// # Errors
    /// The store's refusal or failure.
    pub fn hold(&self) -> Result<(), String> {
        let Some(moved) = self
            .moved
            .as_ref()
            .filter(|moved| !moved.held.load(Ordering::Relaxed))
        else {
            return Ok(());
        };
        self.store()
            .hold_tool_records(&moved.pipeline, STORE_TIMEOUT)
            .map_err(|error| error.to_string())?;
        moved.held.store(true, Ordering::Relaxed);
        Ok(())
    }

    fn store(&self) -> MutexGuard<'_, C> {
        self.store.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Refuses a place `pipeline_id` has left, read again just before entries are deleted.
    ///
    /// # Errors
    /// The store's refusal.
    pub(crate) fn confirm_place(&self, pipeline_id: &str) -> Result<(), String> {
        self.store()
            .confirm_place(pipeline_id, STORE_TIMEOUT)
            .map_err(|error| error.to_string())
    }

    /// Where the record at `path`, as the engine names it, is written. A store with a `control`
    /// block takes the logical path to the place the block names.
    fn current(&self, path: &str) -> String {
        if self.moved.is_some() {
            path.to_owned()
        } else {
            control_object_name(&self.root, path).into_owned()
        }
    }

    /// Where an earlier release wrote the record at `path`, when that is another place: the
    /// object name beside the data, which is no logical path and so stays in the destination.
    fn former(&self, path: &str) -> Option<String> {
        self.moved
            .as_ref()
            .map(|_| control_object_name(&self.root, path).into_owned())
    }

    fn read_named(&self, name: &str) -> Result<Option<VersionedObject>, String> {
        self.store()
            .read(name, STORE_TIMEOUT)
            .map_err(|error| format!("read failed: {error:?}"))
    }

    /// The record at `path` with its generation: where records are written, else where an earlier
    /// release left it, with [`CARRIED`] for its generation.
    fn found(&self, path: &str) -> Result<Option<(Vec<u8>, u64)>, String> {
        if let Some(object) = self.read_named(&self.current(path))? {
            return Ok(Some((object.bytes, object.generation)));
        }
        let Some(former) = self.former(path) else {
            return Ok(None);
        };
        Ok(self
            .read_named(&former)?
            .map(|object| (object.bytes, CARRIED)))
    }

    /// Whether an earlier release left a record at `path` beside the data.
    fn left_beside(&self, path: &str) -> Result<bool, String> {
        match self.former(path) {
            Some(former) => Ok(self.read_named(&former)?.is_some()),
            None => Ok(false),
        }
    }

    /// The text of the object at `path`, as the engine names it (`enrich/<pipeline>/...`).
    ///
    /// # Errors
    /// The store's failure.
    pub fn read_object(&self, path: &str) -> Result<Option<String>, String> {
        let bytes = self.read_control(path)?;
        Ok(bytes.map(|bytes| String::from_utf8_lossy(&bytes).into_owned()))
    }

    fn read_control(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
        if let Some(local) = &self.local_paid
            && is_cache_path(path)
        {
            return local.read(path).map_err(|error| error.to_string());
        }
        Ok(self.found(path)?.map(|(bytes, _)| bytes))
    }

    /// The text at `path` with its generation, as the engine names the path.
    ///
    /// # Errors
    /// The store's failure.
    pub fn read_versioned(&self, path: &str) -> Result<Option<(String, u64)>, String> {
        Ok(self
            .found(path)?
            .map(|(bytes, generation)| (String::from_utf8_lossy(&bytes).into_owned(), generation)))
    }

    /// Replaces the text at `path` when its generation is `expected` (`None`: when nothing is there).
    /// Returns the new generation, or `None` when another writer got there first.
    ///
    /// # Errors
    /// The store's failure.
    pub fn swap_object(
        &self,
        path: &str,
        expected: Option<u64>,
        text: &str,
    ) -> Result<Option<u64>, String> {
        let expected = match expected {
            // The record read beside the data is written in the declared place from now on.
            Some(CARRIED) if self.moved.is_some() => None,
            // Nothing was to be there, and an earlier release left a record.
            None if self.left_beside(path)? => return Ok(None),
            other => other,
        };
        self.hold()?;
        let name = self.current(path);
        match self.store().compare_and_swap(
            &name,
            expected,
            text.as_bytes().to_vec(),
            STORE_TIMEOUT,
        ) {
            Ok(clyote_core::commit::CasResult::Written { generation }) => Ok(Some(generation)),
            Ok(clyote_core::commit::CasResult::Conflict) => Ok(None),
            Err(error) => Err(format!("write failed: {error:?}")),
        }
    }

    /// Writes `text` at `path`, as the engine names it, only when nothing is there.
    ///
    /// # Errors
    /// The store's failure.
    pub fn create_object(&self, path: &str, text: &str) -> Result<CreateOutcome, String> {
        self.create_if_absent(path, text.as_bytes().to_vec())
    }

    /// Writes the record at `path` only when there is none, in the declared place or beside the
    /// data.
    fn create_if_absent(&self, path: &str, bytes: Vec<u8>) -> Result<CreateOutcome, String> {
        if self.left_beside(path)? {
            return Ok(CreateOutcome::AlreadyExists);
        }
        self.hold()?;
        self.create_only(&self.current(path), bytes)
    }

    /// The paths, as the engine names them, of the objects whose path starts with `prefix`, in name
    /// order.
    ///
    /// # Errors
    /// The store's failure, or a store that cannot list.
    pub fn list_objects(&self, prefix: &str) -> Result<Vec<String>, String> {
        if let Some(local) = &self.local_paid
            && is_cache_path(prefix)
        {
            let mut found = local
                .list(prefix, MAX_LISTED_OBJECTS)
                .map_err(|error| error.to_string())?;
            found.sort();
            found.dedup();
            if found.len() > MAX_LISTED_OBJECTS {
                return Err("too many `clyote enrich` objects to list".to_owned());
            }
            return Ok(found);
        }
        let mut found = self.list_named(&self.current(prefix))?;
        if let Some(former) = self.former(prefix) {
            found.extend(self.list_named(&former)?);
        }
        found.sort();
        found.dedup();
        Ok(found)
    }

    /// The prefixes the cached results under `scope` are listed by, one at a time, so that a large
    /// cache is neither refused for its number of entries nor held whole. A declared place lists
    /// by the first digit of the result's id.
    pub(crate) fn cache_pages(&self, scope: &str) -> Vec<String> {
        if self.moved.is_none() {
            return vec![scope.to_owned()];
        }
        "0123456789abcdef"
            .chars()
            .map(|digit| format!("{scope}{digit}"))
            .collect()
    }

    /// The paths, as the engine names them, of the objects one listing of `name` returns.
    fn list_named(&self, name: &str) -> Result<Vec<String>, String> {
        let root = format!("{}/", self.root);
        let listed = self
            .store()
            .list_objects(name, MAX_LISTED_OBJECTS, STORE_TIMEOUT)
            .map_err(|error| format!("list failed: {error:?}"))?;
        Ok(listed
            .into_iter()
            .filter_map(|object| {
                logical_control_path(&self.root, &object.path)
                    .or_else(|| object.path.strip_prefix(&root))
                    // A declared place answers with the logical paths it was asked with.
                    .or_else(|| {
                        (self.moved.is_some() && object.path.starts_with("enrich/"))
                            .then_some(object.path.as_str())
                    })
                    .map(str::to_owned)
            })
            .collect())
    }

    /// Deletes the object at `path` when it is there. `false` when it is not.
    ///
    /// # Errors
    /// The store's failure.
    pub fn delete_object(&self, path: &str) -> Result<bool, String> {
        if let Some(local) = &self.local_paid
            && is_cache_path(path)
        {
            return local.delete(path).map_err(|error| error.to_string());
        }
        self.delete_control_object(path)
    }

    fn delete_control_object(&self, path: &str) -> Result<bool, String> {
        // Beside the data first: a delete that stops half way leaves the newer record.
        let former = match self.former(path) {
            Some(former) => self.delete_named(&former)?,
            None => false,
        };
        Ok(self.delete_named(&self.current(path))? || former)
    }

    fn delete_named(&self, name: &str) -> Result<bool, String> {
        let Some(object) = self.read_named(name)? else {
            return Ok(false);
        };
        self.store()
            .delete_object_generation(name, object.generation, STORE_TIMEOUT)
            .map_err(|error| format!("delete failed: {error:?}"))
    }

    /// Writes `bytes` at `name` only when nothing is there. A name that is already there is left
    /// as it is: the second writer of a content-named object holds the same content.
    fn create_only(&self, name: &str, bytes: Vec<u8>) -> Result<CreateOutcome, String> {
        // A store tells an existing object apart from a failure in its own way, so the name is
        // read again after a failed write: an object there is the outcome, nothing there is the error.
        let written = self.store().create_immutable(name, bytes, STORE_TIMEOUT);
        match written {
            Ok(_) => Ok(CreateOutcome::Created),
            Err(error) => match self.read_named(name)? {
                Some(_) => Ok(CreateOutcome::AlreadyExists),
                None => Err(format!("write failed: {error:?}")),
            },
        }
    }
}

fn cache_name(key: &CacheKey) -> String {
    format!(
        "{CACHE_SCOPE}/cache/{}/{}.json",
        key.operation, key.result_id
    )
}

impl ResultStore<DestinationStore> {
    /// The records of the stage `loaded` behind the process store of its destination, without
    /// creating anything for a plan: in the place its `control` block names, else beside the data.
    pub fn of_stage(
        store: DestinationStore,
        loaded: &ValidatedConfiguration,
        prefix: &str,
    ) -> Self {
        let records = Self::for_process(store, prefix);
        match declared_place(&loaded.destination_type, &loaded.destination_bytes) {
            Some(_) => records.in_control_place(&loaded.pipeline_id),
            None => records,
        }
    }

    /// The records beside the data behind the process store, as a destination with no `control`
    /// block keeps them.
    pub fn for_process(store: DestinationStore, prefix: &str) -> Self {
        // A store in a local directory keeps the paid results of a run beside it.
        let local_paid = store.directory().map(|directory| {
            let suffix = clyote_core::digest::sha256_hex(hidden_root(prefix));
            LocalPaid::new(directory.join(format!(".enrich-paid-{suffix}")))
        });
        Self {
            local_paid,
            ..Self::new(store, prefix)
        }
    }
}

fn is_cache_path(path: &str) -> bool {
    path.starts_with("enrich/shared/cache/")
}

fn result_bytes(result: &CachedResult) -> Result<Vec<u8>, CacheError> {
    let bytes = result.to_json().to_string().into_bytes();
    if bytes.len() > MAX_CACHED_RESULT_BYTES {
        return Err(CacheError("the result is over the 1 MiB limit".to_owned()));
    }
    Ok(bytes)
}

pub(crate) fn local_results(
    entries: &[(CacheKey, CachedResult)],
) -> Result<Vec<(String, Vec<u8>)>, CacheError> {
    entries
        .iter()
        .map(|(key, result)| Ok((format!("enrich/{}", cache_name(key)), result_bytes(result)?)))
        .collect()
}

impl<C: CommitControlPort + Send> ResultCache for ResultStore<C> {
    fn get(&self, key: &CacheKey) -> Result<Option<CachedResult>, CacheError> {
        let path = format!("enrich/{}", cache_name(key));
        let found = match &self.local_paid {
            Some(_) => self
                .read_control(&path)
                .map_err(CacheError)?
                .map(|bytes| (bytes, 0)),
            None => self.found(&path).map_err(CacheError)?,
        };
        let Some((bytes, generation)) = found else {
            return Ok(None);
        };
        // An entry that is not a result is a miss.
        let result = serde_json::from_slice(&bytes)
            .ok()
            .and_then(|value| CachedResult::from_json(&value));
        let carries = self.moved.as_ref().is_some_and(|moved| moved.carries);
        // The answer is used: the declared place gets its own copy. A copy that fails leaves the
        // entry where it was read, and the next use tries again.
        if carries && generation == CARRIED && result.is_some() && self.hold().is_ok() {
            let _ = self.create_only(&self.current(&path), bytes);
        }
        Ok(result)
    }

    fn put(&self, key: &CacheKey, result: &CachedResult) -> Result<(), CacheError> {
        match &self.local_paid {
            Some(local) => local.put(
                vec![(format!("enrich/{}", cache_name(key)), result_bytes(result)?)],
                None,
                false,
            ),
            None => {
                let bytes = result_bytes(result)?;
                self.hold().and_then(|()| {
                    let path = format!("enrich/{}", cache_name(key));
                    self.create_only(&self.current(&path), bytes).map(|_| ())
                })
            }
        }
        .map_err(CacheError)
    }

    fn put_many(&self, entries: &[(CacheKey, CachedResult)]) -> Result<(), CacheError> {
        match &self.local_paid {
            Some(local) if !entries.is_empty() => local
                .put(local_results(entries)?, None, false)
                .map_err(CacheError),
            _ => {
                for (key, result) in entries {
                    self.put(key, result)?;
                }
                Ok(())
            }
        }
    }
}

impl<C: CommitControlPort + Send> TaxonomyLockStore for ResultStore<C> {
    fn read(&self, path: &str) -> Result<Option<String>, LockStoreError> {
        let text = self.read_control(path).map_err(error)?;
        Ok(text.map(|bytes| String::from_utf8_lossy(&bytes).into_owned()))
    }

    fn create(&self, path: &str, contents: &str) -> Result<CreateOutcome, LockStoreError> {
        self.create_if_absent(path, contents.as_bytes().to_vec())
            .map_err(error)
    }
}

fn error(message: String) -> LockStoreError {
    LockStoreError { message }
}

#[cfg(test)]
#[path = "../tests/unit/store/tests.rs"]
mod tests;
