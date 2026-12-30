//! DuckDB-backed control store for the local commit protocol.
use clyote_core::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, ObjectRef, SourceSyncMode,
    VersionedObject,
};
use duckdb::{AccessMode, Connection, Error};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

use crate::*;

/// DuckDB-backed immutable-object and compare-and-swap store for the local
/// commit protocol, shared with the destination writer.
pub struct DuckDbControlStore {
    connection: SharedConnection,
    durable_schema: String,
    /// A fault the sinks of this store apply to a repair window's commit; none unless a test sets it.
    repair_fault: crate::sink::SharedRepairFault,
}

/// Whether the control table is in the database. It has to be a table: a view under its name
/// would run its own SQL wherever the state is read, and is refused. The catalog and the functions
/// are named as the engine's own: a database may hold others of the same names.
fn control_table(connection: &Connection) -> Result<bool, Error> {
    let kind: Option<String> = connection.query_row(
        "SELECT system.main.max(table_type) FROM system.information_schema.tables \
         WHERE table_catalog = system.main.current_database() AND table_schema = 'main' \
         AND system.main.lower(table_name) = 'clyote_control_objects'",
        [],
        |row| row.get(0),
    )?;
    match kind.as_deref() {
        None => Ok(false),
        Some("BASE TABLE") => Ok(true),
        Some(_) => Err(Error::InvalidQuery),
    }
}

/// The connections of a process by database file, each while a store of it is alive.
type Held =
    Mutex<std::collections::BTreeMap<std::path::PathBuf, std::sync::Weak<Mutex<Connection>>>>;

/// The connection this process holds for each database file, while a store of it is alive.
static OPEN: Held = Mutex::new(std::collections::BTreeMap::new());

/// As [`OPEN`], for the connections that only read.
static READING: Held = Mutex::new(std::collections::BTreeMap::new());

impl DuckDbControlStore {
    /// Open the database for a caller that does not know the settings of the destination. The
    /// engine takes the spill folder they may name only from a connection with external access,
    /// so this one is held to its own file by [`Self::apply_resources`], with which a run starts,
    /// and not before. Every other way to open a store holds the connection before its first query.
    pub fn open(path: impl AsRef<std::path::Path>) -> Result<Self, Error> {
        Self::from_connection(crate::open(path)?)
    }

    /// Open the database with `resources` in force from the first statement.
    pub fn open_with_resources(
        path: impl AsRef<std::path::Path>,
        resources: &Resources,
    ) -> Result<Self, Error> {
        crate::read::make_folder(path.as_ref());
        let connection = Connection::open_with_flags(path, resources.pipeline_config()?)?;
        crate::hold_to_its_file(&connection)?;
        Self::from_connection(connection)
    }

    /// Open the database on the one connection this process holds for the file. A tool that keeps
    /// the control store open while a run of the same destination writes shares that connection
    /// with the run: two writers of one file in one process would each keep their own pages.
    pub fn open_shared(
        path: impl AsRef<std::path::Path>,
        resources: &Resources,
    ) -> Result<Self, Error> {
        let key = std::path::absolute(path.as_ref()).map_err(|_| Error::InvalidQuery)?;
        let mut open = OPEN
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        open.retain(|_, connection| connection.strong_count() > 0);
        if let Some(connection) = open.get(&key).and_then(std::sync::Weak::upgrade) {
            let durable_schema = {
                let held = connection.lock().map_err(|_| Error::InvalidQuery)?;
                durable_schema(&held)?
            };
            return Ok(Self {
                connection,
                durable_schema,
                repair_fault: Default::default(),
            });
        }
        let store = Self::open_with_resources(path, resources)?;
        open.insert(key, Arc::downgrade(&store.connection));
        Ok(store)
    }

    /// Open an existing database without creating or changing any files.
    pub fn open_read_only(path: impl AsRef<std::path::Path>) -> Result<Self, Error> {
        Self::open_to_read(path.as_ref(), &Resources::default())
    }

    /// [`Self::open_read_only`] with `resources` in force from the first statement.
    fn open_to_read(path: &std::path::Path, resources: &Resources) -> Result<Self, Error> {
        if !path.to_str().is_some_and(crate::valid_local_database_path) {
            return Err(Error::InvalidQuery);
        }
        let config = resources
            .pipeline_config()?
            .access_mode(AccessMode::ReadOnly)?;
        let connection = Connection::open_with_flags(path, config)?;
        crate::hold_to_its_file(&connection)?;
        Ok(Self {
            durable_schema: durable_schema(&connection)?,
            connection: Arc::new(Mutex::new(connection)),
            repair_fault: Default::default(),
        })
    }

    /// [`Self::open_existing_read_only`] for a command that keeps more than one store of a file:
    /// over the connection this process already holds for it, if any, so that one file is not
    /// opened twice.
    pub fn open_shared_to_read(path: impl AsRef<std::path::Path>) -> Result<Option<Self>, Error> {
        let path = path.as_ref();
        let key = std::path::absolute(path).map_err(|_| Error::InvalidQuery)?;
        for connections in [&OPEN, &READING] {
            let connection = connections
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&key)
                .and_then(std::sync::Weak::upgrade);
            if let Some(connection) = connection {
                let durable_schema = {
                    let held = connection.lock().map_err(|_| Error::InvalidQuery)?;
                    if !control_table(&held)? {
                        return Ok(None);
                    }
                    durable_schema(&held)?
                };
                return Ok(Some(Self {
                    connection,
                    durable_schema,
                    repair_fault: Default::default(),
                }));
            }
        }
        let Some(store) = Self::open_existing_read_only(path)? else {
            return Ok(None);
        };
        READING
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key, Arc::downgrade(&store.connection));
        Ok(Some(store))
    }

    /// Open an existing database for reading only when it already holds `clyote_control_objects`.
    /// Creates nothing; returns `Ok(None)` when the file or the control table does not exist.
    /// Returns an error when the path exists but is not a regular file.
    pub fn open_existing_read_only(
        path: impl AsRef<std::path::Path>,
    ) -> Result<Option<Self>, Error> {
        Self::open_existing_to_read(path.as_ref(), &Resources::default())
    }

    /// [`Self::open_existing_read_only`] with `resources` in force from the first statement.
    pub(crate) fn open_existing_to_read(
        path: &std::path::Path,
        resources: &Resources,
    ) -> Result<Option<Self>, Error> {
        match std::fs::metadata(path) {
            Ok(meta) if !meta.is_file() => return Err(Error::InvalidQuery),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(Error::InvalidQuery),
            Ok(_) => {}
        }
        let store = Self::open_to_read(path, resources)?;
        if !store.has_control_table()? {
            return Ok(None);
        }
        Ok(Some(store))
    }

    /// Open an existing database for writing only when it already holds `clyote_control_objects`.
    /// Creates nothing; returns `Ok(None)` when the file or the control table does not exist.
    /// Returns an error when the path exists but is not a regular file.
    pub fn open_existing(path: impl AsRef<std::path::Path>) -> Result<Option<Self>, Error> {
        Self::open_existing_with_resources(path.as_ref(), &Resources::default())
    }

    /// [`Self::open_existing`] with `resources` in force from the first statement. A run of the
    /// same file, in this process, spills in the folder they name.
    pub(crate) fn open_existing_with_resources(
        path: &std::path::Path,
        resources: &Resources,
    ) -> Result<Option<Self>, Error> {
        match std::fs::metadata(path) {
            Ok(meta) if !meta.is_file() => return Err(Error::InvalidQuery),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(Error::InvalidQuery),
            Ok(_) => {}
        }
        if !path.to_str().is_some_and(crate::valid_local_database_path) {
            return Err(Error::InvalidQuery);
        }
        // The one connection of this process: a run of the same file, in this process, writes
        // through it, and an operator command reads what that run committed.
        let store = Self::open_shared(path, resources)?;
        if !store.has_control_table()? {
            return Ok(None);
        }
        Ok(Some(store))
    }

    fn has_control_table(&self) -> Result<bool, Error> {
        let connection = self.connection.lock().map_err(|_| Error::InvalidQuery)?;
        control_table(&connection)
    }

    pub fn in_memory() -> Result<Self, Error> {
        Self::from_connection(crate::open_in_memory()?)
    }

    fn from_connection(connection: Connection) -> Result<Self, Error> {
        let durable_schema = durable_schema(&connection)?;
        // Before the table is made: a view under its name is never read.
        control_table(&connection)?;
        connection.execute_batch(&create_control_objects_sql(&durable_schema))?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            durable_schema,
            repair_fault: Default::default(),
        })
    }

    fn objects_table(&self) -> String {
        format!("{}.clyote_control_objects", self.durable_schema)
    }

    /// Put `resources` in force on the shared writer connection. A run applies its
    /// destination's settings here, so they hold however the connection was opened. The connection
    /// is then held to its own file. One that already was keeps the spill folder it was opened
    /// with ([`Resources::apply`]).
    pub fn apply_resources(&self, resources: &Resources) -> Result<(), Error> {
        let connection = self.connection.lock().map_err(|_| Error::InvalidQuery)?;
        resources.apply(&connection)?;
        crate::hold_to_its_file(&connection)
    }

    /// The settings the shared writer connection is running under.
    pub fn effective_resources(&self) -> Result<EffectiveResources, Error> {
        let connection = self.connection.lock().map_err(|_| Error::InvalidQuery)?;
        EffectiveResources::read(&connection)
    }

    /// Handle for a destination sink that shares this store's DuckDB writer.
    pub fn connection(&self) -> SharedConnection {
        Arc::clone(&self.connection)
    }

    pub fn record_sink(
        &self,
        streams: impl IntoIterator<
            Item = (
                usize,
                String,
                SourceSyncMode,
                Vec<Vec<String>>,
                Option<String>,
            ),
        >,
    ) -> Result<DuckDbRecordSink, clyote_core::execution::ExecutionError> {
        DuckDbRecordSink::new_shared(self.connection(), streams)
            .map(|sink| sink.with_repair_fault(self.repair_fault.clone()))
    }

    /// Make the sinks of this store fail the commit of one window (of a repair, or of a run that
    /// commits per window), for tests of what a run leaves behind: the window commit that comes
    /// after `after_commits` others fails as `fault` says, and the commits after it are not
    /// touched.
    #[doc(hidden)]
    pub fn inject_repair_commit_fault(&self, after_commits: usize, fault: RepairCommitFault) {
        *self
            .repair_fault
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((after_commits, fault));
    }
}

impl CommitControlPort for DuckDbControlStore {
    fn read(
        &mut self,
        path: &str,
        _timeout: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| CommitError::StoreFailure)?;
        let mut statement = connection
            .prepare(&format!(
                "SELECT generation, bytes FROM {} WHERE path = ?",
                self.objects_table()
            ))
            .map_err(|_| CommitError::StoreFailure)?;
        let mut rows = statement
            .query(duckdb::params![path])
            .map_err(|_| CommitError::StoreFailure)?;
        let Some(row) = rows.next().map_err(|_| CommitError::StoreFailure)? else {
            return Ok(None);
        };
        let generation: i64 = row.get(0).map_err(|_| CommitError::StoreFailure)?;
        let bytes: Vec<u8> = row.get(1).map_err(|_| CommitError::StoreFailure)?;
        let generation = u64::try_from(generation).map_err(|_| CommitError::StoreFailure)?;
        Ok(Some(VersionedObject { bytes, generation }))
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _timeout: std::time::Duration,
    ) -> Result<u64, CommitError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| CommitError::StoreFailure)?;
        connection
            .execute(
                &format!(
                    "INSERT INTO {} (path, generation, bytes, updated_at) VALUES (?, 1, ?, now())",
                    self.objects_table()
                ),
                duckdb::params![path, bytes],
            )
            .map_err(|_| CommitError::StoreFailure)?;
        Ok(1)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _timeout: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| CommitError::StoreFailure)?;
        let transaction = connection
            .transaction()
            .map_err(|_| CommitError::StoreFailure)?;
        let objects = self.objects_table();
        let current = match transaction.query_row(
            &format!("SELECT generation FROM {objects} WHERE path = ?"),
            duckdb::params![path],
            |row| row.get::<_, i64>(0),
        ) {
            Ok(generation) => {
                Some(u64::try_from(generation).map_err(|_| CommitError::StoreFailure)?)
            }
            Err(Error::QueryReturnedNoRows) => None,
            Err(_) => return Err(CommitError::StoreFailure),
        };
        if current != expected_generation {
            transaction
                .rollback()
                .map_err(|_| CommitError::StoreFailure)?;
            return Ok(CasResult::Conflict);
        }
        let generation = current
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(CommitError::StoreFailure)?;
        let generation_i64 = i64::try_from(generation).map_err(|_| CommitError::StoreFailure)?;
        transaction
            .execute(
                &format!("INSERT INTO {objects} (path, generation, bytes, updated_at) VALUES (?, ?, ?, now()) ON CONFLICT (path) DO UPDATE SET generation = excluded.generation, bytes = excluded.bytes, updated_at = excluded.updated_at"),
                duckdb::params![path, generation_i64, bytes],
            )
            .map_err(|_| CommitError::StoreFailure)?;
        transaction
            .commit()
            .map_err(|_| CommitError::StoreFailure)?;
        Ok(CasResult::Written { generation })
    }

    // `collects_objects` stays false: a row written before the table kept the write time has none,
    // so the collection of control objects by age does not run here. Listing by prefix does.
    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        _timeout: std::time::Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| CommitError::StoreFailure)?;
        let mut statement = connection
            .prepare(&format!(
                "SELECT path, generation, COALESCE(epoch_us(updated_at), 0), octet_length(bytes) FROM {} WHERE starts_with(path, ?) ORDER BY path LIMIT ?",
                self.objects_table()
            ))
            .map_err(|_| CommitError::StoreFailure)?;
        let limit = i64::try_from(max_objects.saturating_add(1)).unwrap_or(i64::MAX);
        let mut rows = statement
            .query(duckdb::params![prefix, limit])
            .map_err(|_| CommitError::StoreFailure)?;
        let mut listed = Vec::new();
        while let Some(row) = rows.next().map_err(|_| CommitError::StoreFailure)? {
            if listed.len() == max_objects {
                return Err(CommitError::StagingLimitExceeded);
            }
            let generation: i64 = row.get(1).map_err(|_| CommitError::StoreFailure)?;
            let micros: i64 = row.get(2).map_err(|_| CommitError::StoreFailure)?;
            let bytes: i64 = row.get(3).map_err(|_| CommitError::StoreFailure)?;
            listed.push(ListedObject {
                path: row.get(0).map_err(|_| CommitError::StoreFailure)?,
                generation: u64::try_from(generation).map_err(|_| CommitError::StoreFailure)?,
                updated_at: chrono::DateTime::from_timestamp_micros(micros)
                    .ok_or(CommitError::StoreFailure)?,
                bytes: u64::try_from(bytes).map_err(|_| CommitError::StoreFailure)?,
            });
        }
        Ok(listed)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        _timeout: std::time::Duration,
    ) -> Result<bool, CommitError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| CommitError::StoreFailure)?;
        let generation = i64::try_from(generation).map_err(|_| CommitError::StoreFailure)?;
        let deleted = connection
            .execute(
                &format!(
                    "DELETE FROM {} WHERE path = ? AND generation = ?",
                    self.objects_table()
                ),
                duckdb::params![path, generation],
            )
            .map_err(|_| CommitError::StoreFailure)?;
        Ok(deleted == 1)
    }

    fn verify_output(
        &mut self,
        object: &ObjectRef,
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        self.read_output(object, usize::MAX, timeout).map(|_| ())
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        _timeout: std::time::Duration,
    ) -> Result<Vec<u8>, CommitError> {
        // Check the persisted size before materializing the BLOB so callers'
        // byte limits remain effective for historical destination objects.
        let connection = self
            .connection
            .lock()
            .map_err(|_| CommitError::StoreFailure)?;
        let objects = self.objects_table();
        let mut statement = connection
            .prepare(&format!(
                "SELECT generation, octet_length(bytes) FROM {objects} WHERE path = ?"
            ))
            .map_err(|_| CommitError::StoreFailure)?;
        let mut rows = statement
            .query(duckdb::params![object.path])
            .map_err(|_| CommitError::StoreFailure)?;
        let row = rows.next().map_err(|_| CommitError::StoreFailure)?;
        let Some(row) = row else {
            return Err(CommitError::StoreFailure);
        };
        let generation = u64::try_from(
            row.get::<_, i64>(0)
                .map_err(|_| CommitError::StoreFailure)?,
        )
        .map_err(|_| CommitError::StoreFailure)?;
        let size = usize::try_from(
            row.get::<_, i64>(1)
                .map_err(|_| CommitError::StoreFailure)?,
        )
        .map_err(|_| CommitError::StoreFailure)?;
        drop(rows);
        drop(statement);
        if generation != object.generation || size as u64 != object.bytes || size > max_bytes {
            return Err(CommitError::ManifestIntegrity);
        }
        let bytes: Vec<u8> = connection
            .query_row(
                &format!("SELECT bytes FROM {objects} WHERE path = ?"),
                duckdb::params![object.path],
                |row| row.get(0),
            )
            .map_err(|_| CommitError::StoreFailure)?;
        let digest = hex::encode(Sha256::digest(&bytes));
        if bytes.len() != size || digest != object.sha256 {
            return Err(CommitError::ManifestIntegrity);
        }
        Ok(bytes)
    }
}
