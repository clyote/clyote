//! The local-directory [`FileSink`]: raw files as plain, browsable files at
//! `<root>/raw/<pipeline>/_files/<stream>/<name>`.
//!
//! A file is written to an fsynced temporary file in its own directory and hard-linked into place.
//! The link is create-only, so a name that exists is never replaced (`Exists`), and a reader or a
//! crash sees the whole file or none of it. The directory is synced after the link. The generation
//! is `None`: a local file has no incarnations.
//!
//! What a file system cannot say about a file, its digest and its content type, is written when the
//! file is sealed to `<root>/_clyote/files/<sha256 of the name>.json`, never beside the file, and a
//! rerun reports them without a source call. A record whose size is not the file's is ignored. A
//! file with no record, as an earlier release left it, is downloaded once more for its type
//! ([`FileSink::completes_content_type`]); without that download a rerun hashes it by a bounded
//! read ([`FileSink::adopt`]) and reports it reused.
//! Adopting and touching set the file's modification time to now, which is the age the collector of
//! orphan files reads ([`crate::files_gc`]): a reused file is young again until its row commits.
//! A temporary file a crash left behind (`.clyote-file-*`) is removed by that collector.
use crate::durable::{
    create_dir_all_durable, remove_if_present, remove_quietly, require_inside_home, step, sync_dir,
};
use clyote_core::commit::hidden_area::HIDDEN_AREA;
use clyote_core::execution::FileSinkProvider;
use clyote_core::file_download::{
    CreatedFile, ExistingFile, FileCreate, FileObject, FileSink, FileSinkError, StorageClass,
};
use clyote_core::object_failure::class_of_io;
use serde_json::{Value, json};
use std::cell::Cell;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const READ_BLOCK_BYTES: usize = 64 * 1024;
/// The name every temporary file starts with; the files collector removes old leftovers.
pub(crate) const TEMPORARY_PREFIX: &str = ".clyote-file-";
/// How many temporary names one `create` tries before it gives up. A name is taken only by a
/// leftover of a crashed process that had the same process ID.
const TEMPORARY_ATTEMPTS: usize = 64;
/// The scheme of the path a local file reports.
const FILE_URI_PREFIX: &str = "file://";
/// The folder of the hidden area that holds what was recorded about each landed file.
const RECORDS_DIRECTORY: &str = "files";
/// The most bytes of a record that are read.
const MAX_RECORD_BYTES: u64 = 4096;

static TEMPORARY_COUNTER: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// The class of the last file-system error a call of this thread's sink met. The stage asks for
    /// it right after a failed call, on the thread that made the call, so it is kept per thread; a
    /// call clears it first, so a failure that has no file-system error (`Exists`, `Integrity`)
    /// reports none.
    static LAST_CLASS: Cell<Option<StorageClass>> = const { Cell::new(None) };
}

fn forget_class() {
    LAST_CLASS.with(|class| class.set(None));
}

/// Opens one [`LocalFileSink`] per worker over the same directory.
pub struct LocalFileSinks {
    root: PathBuf,
}

impl LocalFileSinks {
    /// Sinks that land below `root`, the destination directory.
    #[must_use]
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }
}

impl FileSinkProvider for LocalFileSinks {
    fn open(&self, _upload_chunk_bytes: usize) -> Result<Box<dyn FileSink + Send>, FileSinkError> {
        Ok(Box::new(LocalFileSink::new(&self.root)))
    }
}

/// The digest and the content type recorded for a file.
struct Record {
    sha256: String,
    content_type: Option<String>,
}

/// A content type as a sink reports it: the empty text is one that is not known.
fn known(content_type: &str) -> Option<String> {
    Some(content_type)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

/// A sink over one directory.
pub struct LocalFileSink {
    root: PathBuf,
}

/// Whether `name` is `/`-separated, each segment non-empty and neither `.` nor `..`.
fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .split('/')
            .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

/// What an I/O error says to the stage: a missing file or directory is `NotFound`, a timeout is
/// `Deadline`, and every other error of the file system is `Storage`.
fn io_error(error: std::io::Error) -> FileSinkError {
    LAST_CLASS.with(|class| class.set(Some(class_of_io(error.kind()))));
    match error.kind() {
        ErrorKind::NotFound => FileSinkError::NotFound,
        ErrorKind::TimedOut => FileSinkError::Deadline,
        _ => FileSinkError::Storage,
    }
}

impl LocalFileSink {
    /// A sink below `root`. A relative root is read against the working directory now, so every
    /// reported path is absolute.
    #[must_use]
    pub fn new(root: &Path) -> Self {
        Self {
            root: std::path::absolute(root).unwrap_or_else(|_| root.to_path_buf()),
        }
    }

    fn target(&self, name: &str) -> Result<PathBuf, FileSinkError> {
        if safe_name(name) {
            Ok(self.root.join(name))
        } else {
            Err(FileSinkError::InvalidInput)
        }
    }

    fn uri(path: &Path) -> String {
        format!("{FILE_URI_PREFIX}{}", path.display())
    }

    /// Where the record of the file `name` lies. It is named by a digest, so that no file name is
    /// too long for it.
    fn record_path(&self, name: &str) -> PathBuf {
        self.root
            .join(HIDDEN_AREA)
            .join(RECORDS_DIRECTORY)
            .join(format!("{}.json", clyote_core::digest::sha256_hex(name)))
    }

    /// The record of the file `name` of `bytes`: none without one, with one that does not read, or
    /// with one of another size.
    fn record_of(&self, name: &str, bytes: u64) -> Option<Record> {
        let file = File::open(self.record_path(name)).ok()?;
        let record: Value = serde_json::from_reader(file.take(MAX_RECORD_BYTES)).ok()?;
        if record["bytes"].as_u64()? != bytes {
            return None;
        }
        Some(Record {
            sha256: record["sha256"].as_str()?.to_owned(),
            content_type: record["content_type"].as_str().and_then(known),
        })
    }

    /// Write the record of the file at `path`, whole or not at all, in place of an older one.
    fn write_record(
        &self,
        path: &Path,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<(), FileSinkError> {
        let name = path
            .strip_prefix(&self.root)
            .ok()
            .and_then(Path::to_str)
            .ok_or(FileSinkError::InvalidInput)?;
        let target = self.record_path(name);
        let directory = target.parent().ok_or(FileSinkError::InvalidInput)?;
        require_inside_home(directory).map_err(io_error)?;
        create_dir_all_durable(directory).map_err(io_error)?;
        let record =
            json!({"bytes": bytes, "sha256": sha256, "content_type": content_type}).to_string();
        let (temporary, file) = open_temporary(directory)?;
        let result = stage(file, &mut record.as_bytes()).and_then(|()| {
            fs::rename(&temporary, &target)
                .and_then(|()| sync_dir(directory))
                .map_err(io_error)
        });
        remove_quietly(&temporary, step::FILE_TEMP_REMOVE);
        result
    }

    fn path_of(&self, uri: &str) -> Result<PathBuf, FileSinkError> {
        let path = PathBuf::from(
            uri.strip_prefix(FILE_URI_PREFIX)
                .ok_or(FileSinkError::InvalidInput)?,
        );
        if path.starts_with(&self.root) {
            Ok(path)
        } else {
            Err(FileSinkError::InvalidInput)
        }
    }
}

impl FileSink for LocalFileSink {
    fn existing(&mut self, name: &str) -> Result<Option<ExistingFile>, FileSinkError> {
        forget_class();
        let path = self.target(name)?;
        match fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => {
                let (sha256, content_type) = self
                    .record_of(name, metadata.len())
                    .map_or((None, None), |record| {
                        (Some(record.sha256), record.content_type)
                    });
                Ok(Some(ExistingFile {
                    path: Self::uri(&path),
                    generation: None,
                    bytes: metadata.len(),
                    sha256,
                    content_type,
                }))
            }
            // Something other than a file holds the name.
            Ok(_) => Err(FileSinkError::InvalidInput),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io_error(error)),
        }
    }

    fn touch(&mut self, file: &ExistingFile) -> Result<(), FileSinkError> {
        forget_class();
        refresh_age(&self.path_of(&file.path)?)
    }

    fn adopt(&mut self, file: &ExistingFile, max_bytes: u64) -> Result<FileObject, FileSinkError> {
        forget_class();
        let path = self.path_of(&file.path)?;
        let mut reader = File::open(&path).map_err(io_error)?;
        let mut digest = clyote_core::digest::BodyDigest::new();
        let mut block = vec![0_u8; READ_BLOCK_BYTES];
        let mut bytes = 0_u64;
        loop {
            let read = reader.read(&mut block).map_err(io_error)?;
            if read == 0 {
                break;
            }
            bytes += read as u64;
            if bytes > max_bytes {
                return Err(FileSinkError::InvalidInput);
            }
            digest.update(&block[..read]);
        }
        refresh_age(&path)?;
        Ok(FileObject {
            path: file.path.clone(),
            generation: None,
            bytes,
            sha256: digest.finalize_hex(),
            content_type: file.content_type.clone(),
        })
    }

    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        forget_class();
        let target = self.target(request.name)?;
        let directory = target.parent().ok_or(FileSinkError::InvalidInput)?;
        create_dir_all_durable(directory).map_err(io_error)?;
        let (temporary, file) = open_temporary(directory)?;
        // A record left by a file that was here before says nothing about this one.
        let result = stage(file, source)
            .and_then(|()| link(&temporary, &target, directory))
            .and_then(|()| {
                remove_if_present(&self.record_path(request.name))
                    .map(|_| ())
                    .map_err(io_error)
            });
        // The temporary name is never left behind, whatever happened. One that cannot be removed
        // does not change the result: it is said, and the files collector removes it when it is old.
        remove_quietly(&temporary, step::FILE_TEMP_REMOVE);
        result.map(|()| CreatedFile {
            path: Self::uri(&target),
            generation: None,
        })
    }

    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<FileObject, FileSinkError> {
        forget_class();
        let path = self.path_of(&created.path)?;
        if fs::metadata(&path).map_err(io_error)?.len() != bytes {
            return Err(FileSinkError::Integrity);
        }
        self.write_record(&path, sha256, bytes, content_type)?;
        Ok(FileObject {
            path: created.path.clone(),
            generation: None,
            bytes,
            sha256: sha256.to_owned(),
            content_type: known(content_type),
        })
    }

    fn completes_content_type(&self) -> bool {
        true
    }

    fn storage_class(&self) -> Option<StorageClass> {
        LAST_CLASS.with(Cell::get)
    }
}

/// Set a file's modification time to now: the age the orphan collector reads.
fn refresh_age(path: &Path) -> Result<(), FileSinkError> {
    OpenOptions::new()
        .write(true)
        .open(path)
        .and_then(|file| file.set_modified(std::time::SystemTime::now()))
        .map_err(io_error)
}

/// Create a new temporary file in `directory`. A name that exists is a leftover of a crashed
/// process with the same process ID, so the next name is tried; no leftover is ever reused.
pub(crate) fn open_temporary(directory: &Path) -> Result<(PathBuf, File), FileSinkError> {
    for _ in 0..TEMPORARY_ATTEMPTS {
        let temporary = directory.join(format!(
            "{TEMPORARY_PREFIX}{}-{}",
            std::process::id(),
            TEMPORARY_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
        {
            Ok(file) => return Ok((temporary, file)),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => return Err(io_error(error)),
        }
    }
    Err(FileSinkError::Storage)
}

/// Write `source` into the new fsynced temporary `file`. A source error stores nothing.
pub(crate) fn stage(mut file: File, source: &mut (dyn Read + Send)) -> Result<(), FileSinkError> {
    let mut block = vec![0_u8; READ_BLOCK_BYTES];
    loop {
        let read = source.read(&mut block).map_err(|_| FileSinkError::Source)?;
        if read == 0 {
            break;
        }
        file.write_all(&block[..read]).map_err(io_error)?;
    }
    file.flush().map_err(io_error)?;
    file.sync_all().map_err(io_error)
}

/// Make `temporary` visible at `target` without replacing anything, then sync the directory.
pub(crate) fn link(temporary: &Path, target: &Path, directory: &Path) -> Result<(), FileSinkError> {
    match fs::hard_link(temporary, target) {
        Ok(()) => sync_dir(directory).map_err(io_error),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => Err(FileSinkError::Exists),
        Err(error) => Err(io_error(error)),
    }
}

#[cfg(test)]
#[path = "../tests/unit/file_sink/tests.rs"]
mod tests;
