//! The `local` destination type: the core's shared immutable-object rules over a directory.
//!
//! ```yaml
//! type: local
//! path: /var/lib/clyote/raw   # absolute; created at the first run
//! format: parquet
//! write_mode: append
//! schema: { ... }
//! ```
//!
//! The data namespace of this destination is the directory, so the run's control state and its
//! objects share one store, as a Cloud Storage destination keeps both in its bucket.
//!
//! `path` may be left out. The store is then `control/<pipeline id>` of the Pipeline's root
//! ([`Folders::local_root`]) and, unless `layout: staging` says otherwise, each committed table is
//! also written as files to `data/<pipeline id>/<table>/` of that root ([`crate::LocalPublished`]).
//!
//! When that root is not the project of the document (`CLYOTE_CONFIG_DIR`, or a document in no
//! `pipelines/` folder), documents of other folders reach the same store. The first run keeps the
//! folder of its document in the store ([`claim_store`]), and a document of another folder is
//! refused.
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use clyote_core::Diagnostic;
use clyote_core::destinations::{
    ControlAccess, ControlHandle, ControlOpenError, ControlRequest, DestinationContract,
    DestinationFlags, DestinationOperation, DestinationRegistration, LoadedDestination,
    ObjectDestinationContract, OperationCapabilities, RegistrationError, StorageRequirements,
    StreamSelection,
};
use clyote_core::home::Folders;
use clyote_core::product::HOME_DIRECTORY;
use clyote_object_store::flat_parts::{
    FLAT_PARTS_LAYOUT, LAYOUT_FIELD, STAGING_LAYOUT, validate_layout,
};
use serde_json::{Value, json};

pub const LOCAL_DESTINATION_TYPE: &str = "local";
/// The destination field that holds the directory.
const PATH_FIELD: &str = "path";
/// The folder `data/` and `control/` lie in, set for a destination without a `path`
/// ([`LocalDestinationContract::default_settings`]). No document writes it.
pub const DATA_ROOT_FIELD: &str = "data_root";
/// The folder of the root that holds the store of each Pipeline without a `path`.
const CONTROL_DIRECTORY: &str = "control";
/// The folder of the Pipeline file, set beside [`DATA_ROOT_FIELD`]. No document writes it.
const DOCUMENT_FOLDER_FIELD: &str = "document_folder";
/// Set beside them when documents of other folders reach the same root. No document writes it.
const SHARED_ROOT_FIELD: &str = "shared_root";
/// The relative `path`s an earlier release was given, which its documentation and `create pipeline`
/// used: where the state of a Pipeline whose `path` was removed still is.
const FORMER_PATHS: [&str; 2] = ["data", "data/raw"];
/// The file of such a store that names the folder of the documents it belongs to.
const DOCUMENT_FOLDER_FILE: &str = ".clyote-document-folder";
/// Object-destination fields this type does not take: Iceberg tables are published through a
/// catalog this type has none of.
const NOT_LOCAL: &[&str] = &["bucket", "table", "iceberg"];
const FLAGS: DestinationFlags = DestinationFlags {
    retries_expired_runs: true,
    skip_previous_object_reads: false,
    accepts_files: true,
};
const OBJECT: ObjectDestinationContract = ObjectDestinationContract::new(LOCAL_DESTINATION_TYPE)
    .with_uri_prefix("file://")
    .with_namespace_field(PATH_FIELD);

/// Whether `path` names a store directory: the core's rule for an absolute directory written one
/// way. A pure check of the text; it touches no file.
pub fn valid_local_path(path: &str) -> bool {
    clyote_core::destinations::valid_absolute_directory(path)
}

/// A store whose root documents of several folders share, and the folder of the document at hand.
struct SharedStore<'a> {
    store: &'a str,
    folder: &'a str,
}

impl<'a> SharedStore<'a> {
    fn of(destination: &'a Value) -> Option<Self> {
        destination.get(SHARED_ROOT_FIELD)?;
        Some(Self {
            store: destination.get(PATH_FIELD)?.as_str()?,
            folder: destination.get(DOCUMENT_FOLDER_FIELD)?.as_str()?,
        })
    }

    fn marker(&self) -> PathBuf {
        Path::new(self.store).join(DOCUMENT_FOLDER_FILE)
    }

    /// The folder the store is kept for, when that is not this one.
    fn kept_for_another(&self) -> Option<String> {
        let kept = std::fs::read(self.marker()).ok()?;
        let kept = String::from_utf8_lossy(&kept).into_owned();
        (kept != self.folder).then_some(kept)
    }

    fn refusal(&self, kept: &str) -> String {
        format!(
            "{STORE_SHARED}: {store} holds the state of a Pipeline of this id in {kept}, and this \
             document is in {folder}. Outside a project, Pipelines with one id share that \
             directory, so nothing was done. Write `path` in the destination, with a directory of \
             its own. If this is the same Pipeline and its folder was renamed or moved, delete \
             {marker} and run again.",
            store = self.store,
            folder = self.folder,
            marker = self.marker().display(),
        )
    }
}

const STORE_SHARED: &str = "CLY-DESTINATION-STORE-SHARED";

/// Keeps, in a store that exists and that documents of other folders reach too, the folder of the
/// document that writes it. Nothing is done for any other destination.
///
/// # Errors
/// `CLY-DESTINATION-STORE-SHARED`, with a line on stderr that names both folders, when the store is
/// kept for another folder; `storage_failed` when the folder cannot be written or read.
pub fn claim_store(destination: &Value) -> Result<(), &'static str> {
    let Some(shared) = SharedStore::of(destination) else {
        return Ok(());
    };
    let marker = shared.marker();
    if crate::published::write_create_only(&marker, shared.folder.as_bytes())
        .map_err(|_| "storage_failed")?
    {
        return Ok(());
    }
    let kept = std::fs::read(&marker).map_err(|_| "storage_failed")?;
    if kept == shared.folder.as_bytes() {
        return Ok(());
    }
    clyote_core::errln!("{}", shared.refusal(&String::from_utf8_lossy(&kept)));
    Err(STORE_SHARED)
}

/// Whether the store at `directory` holds a commit pointer of `pipeline_id`. Nothing is created.
fn holds_pipeline(directory: &Path, pipeline_id: &str) -> bool {
    use clyote_core::commit::CommitControlPort as _;
    crate::LocalObjectStore::open_existing(directory.to_path_buf()).is_ok_and(|mut store| {
        let pointer = clyote_core::commit::pointer_path(pipeline_id);
        matches!(store.read(&pointer, Duration::from_secs(10)), Ok(Some(_)))
    })
}

/// The line of a run of a destination without a `path` that starts from nothing while a store an
/// earlier release wrote beside the Pipeline holds its state. `None` for every other run.
#[must_use]
pub fn former_store_warning(destination: &Value, pipeline_id: &str) -> Option<String> {
    let store = destination.get(PATH_FIELD)?.as_str()?;
    let folder = Path::new(destination.get(DOCUMENT_FOLDER_FIELD)?.as_str()?);
    if holds_pipeline(Path::new(store), pipeline_id) {
        return None;
    }
    FORMER_PATHS.into_iter().find_map(|former| {
        let directory = folder.join(former);
        holds_pipeline(&directory, pipeline_id).then(|| {
            format!(
                "warning: {store} holds no run of Pipeline {pipeline_id}, so this run starts from \
                 the beginning, while {directory} holds its state. To go on from that state, write \
                 `path: {former}` in the destination.",
                directory = directory.display(),
            )
        })
    })
}

/// The folder of `document` as the file system spells it.
fn folder_of(document: &Path) -> Option<String> {
    let document = std::path::absolute(document).ok()?;
    let folder = document.parent()?;
    let folder =
        std::fs::canonicalize(folder).unwrap_or_else(|_| clyote_core::candidate::resolved(folder));
    folder.to_str().map(str::to_owned)
}

/// Register the local destination through the same boundary as other adapters.
///
/// # Errors
/// Returns registry conflicts; repeated registration is idempotent.
pub fn register_local() -> Result<(), RegistrationError> {
    clyote_core::destinations::register(DestinationRegistration {
        destination_type: LOCAL_DESTINATION_TYPE,
        contract: Arc::new(LocalDestinationContract),
        flags: FLAGS,
        terminal_records: None,
    })
    .map(|_| ())
}

pub struct LocalDestinationContract;

impl DestinationContract for LocalDestinationContract {
    fn keeps_control_on_this_machine(&self) -> bool {
        true
    }

    fn supports_control_store(&self) -> bool {
        true
    }

    /// The directory the destination names holds the control records beside the objects. A
    /// directory that does not exist has no run in it, and nothing is created unless the caller
    /// asked to create on write.
    fn open_control(
        &self,
        request: ControlRequest<'_>,
    ) -> Result<Option<ControlHandle>, ControlOpenError> {
        let destination = request
            .loaded
            .plan
            .destination()
            .ok_or(ControlOpenError::Invalid("destination_invalid"))?;
        if !valid_local_path(&destination.bucket) {
            return Err(ControlOpenError::Invalid("destination_invalid"));
        }
        let root = std::path::PathBuf::from(&destination.bucket);
        match std::fs::metadata(&root) {
            Ok(meta) if !meta.is_dir() => return Err(ControlOpenError::Unavailable),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if !matches!(request.access, ControlAccess::CreateOrWrite) {
                    return Ok(None);
                }
            }
            Err(_) => return Err(ControlOpenError::Unavailable),
            Ok(_) => {}
        }
        let store = match request.access {
            ControlAccess::ReadOnly => crate::LocalObjectStore::open_existing(root).map(Some),
            ControlAccess::ReadWrite => crate::LocalObjectStore::open_existing_for_write(root),
            ControlAccess::CreateOrWrite => crate::LocalObjectStore::new(root).map(Some),
        }
        .map_err(|_| ControlOpenError::Unavailable)?;
        Ok(store.map(|store| ControlHandle::new(store, destination.bucket.clone())))
    }

    fn storage_requirements(&self) -> StorageRequirements {
        OBJECT.storage_requirements()
    }

    fn valid_data_storage(&self, namespace: &str) -> bool {
        valid_local_path(namespace)
    }

    fn object_uri(&self, namespace: &str, path: &str) -> Option<String> {
        OBJECT.object_uri(namespace, path)
    }

    fn capabilities(&self, operation: DestinationOperation) -> Option<OperationCapabilities> {
        OBJECT.capabilities(operation)
    }

    fn specification(&self) -> Option<Value> {
        let mut spec = OBJECT.specification()?;
        let properties = &mut spec["connection_specification"]["properties"];
        for field in NOT_LOCAL {
            if let Some(properties) = properties.as_object_mut() {
                properties.remove(*field);
            }
        }
        properties[PATH_FIELD] = json!({
            "type": "string", "minLength": 2, "maxLength": clyote_core::destinations::MAX_DIRECTORY_PATH_BYTES,
            "description": format!(
                "Absolute path of the directory that holds the control state and the committed objects, and, with layout: flat_parts, the tables under data/. Created at the first run. A local file system on one machine; not a network mount. A Pipeline that leaves it out keeps the control state in control/<pipeline id> and the tables in data/<pipeline id>/<table>/ of its project (the folder above pipelines/), or of ~/{HOME_DIRECTORY}."
            )
        });
        properties[LAYOUT_FIELD] = json!({
            "type": "string", "enum": [STAGING_LAYOUT, FLAT_PARTS_LAYOUT],
            "description": "flat_parts: after each commit, the committed rows are also written as files to data/<pipeline id>/<table>/, which any tool can read; the default when path is left out. staging: only the destination's own store; the default when path is written."
        });
        // Left out, `path` is derived from the Pipeline's place.
        if let Some(required) = spec["connection_specification"]["required"].as_array_mut() {
            required.retain(|field| field != PATH_FIELD);
        }

        Some(spec)
    }

    /// The object fields with `path` where they have `bucket`, with `layout`, and without the
    /// Iceberg fields.
    fn allowed_fields(&self) -> &'static [&'static str] {
        static FIELDS: OnceLock<Vec<&'static str>> = OnceLock::new();
        FIELDS
            .get_or_init(|| {
                OBJECT_FIELDS
                    .iter()
                    .copied()
                    .filter(|field| !NOT_LOCAL.contains(field))
                    .chain([PATH_FIELD, LAYOUT_FIELD])
                    .collect()
            })
            .as_slice()
    }

    /// Without a `path`, the store is `control/<pipeline id>` of the root of the Pipeline file
    /// `document`, and the root is kept as [`DATA_ROOT_FIELD`]. Without a root nothing is given,
    /// and `path` is required.
    fn default_settings(
        &self,
        pipeline_id: &str,
        document: Option<&Path>,
        destination: &mut Value,
    ) {
        if destination.get("type").and_then(Value::as_str) != Some(LOCAL_DESTINATION_TYPE)
            || destination.get(PATH_FIELD).is_some()
            || !clyote_core::commit::valid_segment(pipeline_id)
        {
            return;
        }
        let folders = Folders::of_process();
        let Some((document, root)) =
            document.and_then(|document| Some((document, folders.local_root(document)?)))
        else {
            return;
        };
        let (folder, shared) = (folder_of(document), folders.shares_local_root(&root));
        let control = root
            .join(CONTROL_DIRECTORY)
            .join(clyote_core::raw_names::folder_name(pipeline_id));
        if let (Some(root), Some(control)) = (root.to_str(), control.to_str())
            && let Some(destination) = destination.as_object_mut()
        {
            destination.insert(PATH_FIELD.to_owned(), json!(control));
            destination.insert(DATA_ROOT_FIELD.to_owned(), json!(root));
            destination
                .entry(LAYOUT_FIELD)
                .or_insert_with(|| json!(FLAT_PARTS_LAYOUT));
            destination.remove(DOCUMENT_FOLDER_FIELD);
            destination.remove(SHARED_ROOT_FIELD);
            if let Some(folder) = folder {
                destination.insert(DOCUMENT_FOLDER_FIELD.to_owned(), json!(folder));
                if shared {
                    destination.insert(SHARED_ROOT_FIELD.to_owned(), json!(true));
                }
            }
        }
    }

    fn internal_fields(&self) -> &'static [&'static str] {
        &[DATA_ROOT_FIELD, DOCUMENT_FOLDER_FIELD, SHARED_ROOT_FIELD]
    }

    fn files_in_data_folders(&self, destination: &Value) -> bool {
        destination.get(DATA_ROOT_FIELD).is_some()
    }

    /// A relative `path` is bound to the directory of the document that names it. The core hands
    /// the document to its registered adapter for this, so no destination field is known there.
    fn resolve_document(
        &self,
        document_path: &Path,
        destination: &mut Value,
    ) -> Result<(), Vec<Diagnostic>> {
        if destination.get("type").and_then(Value::as_str) != Some(LOCAL_DESTINATION_TYPE) {
            return Ok(());
        }
        if let Some(shared) = SharedStore::of(destination)
            && let Some(kept) = shared.kept_for_another()
        {
            clyote_core::errln!("{}", shared.refusal(&kept));
            return Err(vec![clyote_core::diagnostic(
                STORE_SHARED,
                "destination",
                "/path",
                "The directory of this Pipeline holds the state of a document in another folder; write path.",
            )]);
        }
        let Some(path) = destination.get(PATH_FIELD).and_then(Value::as_str) else {
            return Ok(());
        };
        if Path::new(path).is_absolute() || path.trim().is_empty() {
            return Ok(());
        }
        let relative = path.strip_prefix("./").unwrap_or(path);
        if relative.starts_with('~')
            || relative.contains(['\\', ':'])
            || relative.chars().any(char::is_control)
            || relative
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == "..")
        {
            return Err(vec![clyote_core::diagnostic(
                "CLY-DESTINATION-PATH-INVALID",
                "destination",
                "/path",
                "A relative local path must have no parent, empty or dot segment, no trailing slash, backslash, tilde prefix or control character.",
            )]);
        }
        let parent = document_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        // A Pipeline that is checked before it is written has no folder yet: `create pipeline`
        // holds it in memory.
        let base = std::fs::canonicalize(parent).or_else(|error| {
            if clyote_core::candidate::holds_below(parent) {
                Ok(clyote_core::candidate::resolved(parent))
            } else {
                Err(error)
            }
        });
        let base = base.map_err(|_| {
            vec![clyote_core::diagnostic(
                "CLY-DESTINATION-PATH-INVALID",
                "destination",
                "/path",
                "The directory of the Pipeline file could not be resolved.",
            )]
        })?;
        let resolved = base.join(relative);
        let resolved = resolved.to_str().ok_or_else(|| {
            vec![clyote_core::diagnostic(
                "CLY-DESTINATION-PATH-INVALID",
                "destination",
                "/path",
                "The local store path must be valid UTF-8.",
            )]
        })?;
        destination[PATH_FIELD] = Value::String(resolved.to_owned());
        Ok(())
    }

    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let mut errors = OBJECT.validate(destination, streams);
        errors.retain(|error| error.code != "CLY-DESTINATION-BUCKET-INVALID");
        for error in &mut errors {
            if error.code == "CLY-DESTINATION-BUCKET-REQUIRED" {
                error.code = "CLY-DESTINATION-PATH-REQUIRED";
                error.message = "A local destination without path needs a home folder to keep its data in; set HOME, or write path.";
            }
        }
        errors.extend(validate_layout(destination));
        // The root is the one the store was derived from, never a place a document chooses.
        if let Some(root) = destination.get(DATA_ROOT_FIELD) {
            let holds_store = root
                .as_str()
                .zip(destination.get(PATH_FIELD).and_then(Value::as_str))
                .is_some_and(|(root, path)| {
                    Path::new(path).parent() == Some(&Path::new(root).join(CONTROL_DIRECTORY))
                });
            if !holds_store {
                errors.push(Diagnostic {
                    http_error: None,
                    code: "CLY-DESTINATION-PATH-INVALID",
                    document: "destination",
                    path: format!("/{DATA_ROOT_FIELD}"),
                    message: "data_root is set for a destination without a path, never written; remove it.",
                });
            }
        }
        // The shared rules accept any non-empty namespace; the directory rule is this adapter's.
        if let Some(path) = destination.get(PATH_FIELD).and_then(Value::as_str)
            && !path.trim().is_empty()
            && !valid_local_path(path)
        {
            let (code, message) = if Path::new(path).is_absolute() {
                (
                    "CLY-DESTINATION-PATH-INVALID",
                    "A local destination path must have no empty, dot or dot-dot segment, no trailing slash, no backslash and no control character.",
                )
            } else {
                (
                    "CLY-DESTINATION-PATH-RELATIVE",
                    "A local destination path must be absolute: it names one directory whatever the working directory is.",
                )
            };
            errors.push(Diagnostic {
                http_error: None,
                code,
                document: "destination",
                path: format!("/{PATH_FIELD}"),
                message,
            });
        }
        errors
    }

    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        OBJECT.load(destination)
    }
}

/// The destination fields of a shared object destination, which this type adapts.
const OBJECT_FIELDS: &[&str] = clyote_core::destinations::OBJECT_DESTINATION_FIELDS;

/// The URI of a run's manifest object: a `file://` URI of the object's name under the store
/// directory. The store keeps each object under a hashed file name, so the URI identifies the
/// object and is not a path to open.
pub fn local_run_manifest_uri(path: &str, pipeline_id: &str, run_id: &str) -> String {
    OBJECT
        .object_uri(
            path,
            &clyote_core::commit::run_manifest_path(pipeline_id, run_id),
        )
        .expect("the object contract always represents a namespace and relative path")
}

#[cfg(test)]
#[path = "../tests/unit/local_destination/tests.rs"]
mod tests;
