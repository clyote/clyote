//! Native local DuckDB destination support.
//!
//! This optional local adapter validates DuckDB destination settings and stages
//! source pages in DuckDB without retaining the complete extraction in memory.

use duckdb::{Config, Connection, Error};
use std::sync::{Arc, Mutex};

mod apply;
mod columns;
mod config;
mod control;
mod folder;
mod read;
mod receipt;
mod refusal;
mod resources;
mod run;
mod runtime;
mod sink;
pub mod source;
mod source_refusal;
mod staging;
mod where_rules;

pub use config::{
    DestinationConfig, DuckDbDestinationContract, LoadedDuckDb, destination_config, register,
    valid_local_database_path,
};
pub use control::DuckDbControlStore;
pub use receipt::{
    DuckDbCommitRecord, DuckDbPublishReceipt, DuckDbTerminalRecords, PublishedStream,
};
pub(crate) use receipt::{object_ref, read_durable_receipt, validate_commit_record};
pub use resources::{EffectiveResources, Resources};
pub use run::{duckdb_run_lease_policy, run_duckdb_with_ports};
pub use runtime::DuckDbRuntime;
pub use sink::{DuckDbRecordSink, RepairCommitFault, StagedRun};
pub use source::{DuckDbSource, register_source};
pub use staging::StagingManifest;

const DESTINATION_TYPE: &str = "duckdb";
const OUTPUT_FORMAT: &str = "duckdb-typed-row-v2";
pub const DUCKDB_COMMIT_PREFIX: &str = "duckdb-commits";
const SUPPORTED_FIELDS: &[&str] = &[
    "type",
    "path",
    "table_prefix",
    "write_mode",
    "schema",
    "stream_schemas",
    "reject_empty_overwrite",
    "memory_limit_bytes",
    "threads",
    "temp_directory",
    "max_temp_directory_bytes",
];

/// One DuckDB writer connection shared by the run coordinator, control store,
/// and page sink. The mutex serializes effects rather than opening competing
/// writers on the same database file.
pub type SharedConnection = Arc<Mutex<Connection>>;

/// The configuration every connection starts from: DuckDB neither downloads an extension nor loads
/// one by itself, so no statement, also one of a view in a database file, brings in code from
/// outside the library. The extensions inside the library are loaded when a database opens and
/// need neither setting. It is set here, not only where the library is compiled, so that a build
/// with another libduckdb does the same.
pub(crate) fn connection_config() -> Result<Config, Error> {
    Config::default().enable_autoload_extension(false)
}

/// Holds an open connection to its own database: it reaches no other file and no host. Run it
/// before the first query, so nothing the database holds, such as a view, is read without it.
///
/// It is set on the open database and not with the open flag: what stays allowed (the file, its
/// write-ahead log and the spill folder) is then what the engine opened, also behind a symbolic
/// link. The engine does not turn it on again, nor change the spill folder after it. The proxy
/// settings start from the environment of the machine, password included, and are emptied.
///
/// The engine allows its write-ahead log as `<path>.wal`, and writes that of a path with a `?`
/// before the `?`: those names are allowed here, and no other.
pub(crate) fn hold_to_its_file(connection: &Connection) -> Result<(), Error> {
    if let Some(names) = connection.path().and_then(log_names_before_query)
        && !is_held(connection)?
    {
        let names = names.map(|name| format!("'{}'", sql_literal(&name)));
        connection.execute_batch(&format!("SET allowed_paths = [{}]", names.join(", ")))?;
    }
    connection.execute_batch(
        "SET enable_external_access = false; SET http_proxy = ''; \
         SET http_proxy_username = ''; SET http_proxy_password = ''",
    )
}

/// Whether [`hold_to_its_file`] was run on the connection.
pub(crate) fn is_held(connection: &Connection) -> Result<bool, Error> {
    connection.query_row(
        "SELECT NOT system.main.current_setting('enable_external_access')::BOOLEAN",
        [],
        |row| row.get(0),
    )
}

/// The names of the write-ahead log of the database at `path` where they are not `path` and a
/// suffix: the engine reads what follows a `?` as the query of an address, except in a long
/// Windows path, and puts the suffix before it.
fn log_names_before_query(path: &std::path::Path) -> Option<[String; 3]> {
    let path = path.to_str().filter(|path| !path.starts_with(r"\\?\"))?;
    let (name, query) = path.split_once('?')?;
    Some([".wal", ".wal.checkpoint", ".wal.recovery"].map(|log| format!("{name}{log}?{query}")))
}

/// Open a DuckDB database at a caller-selected local path.
///
/// The caller is responsible for validating and resolving the path before
/// invoking this function; errors returned here must never include SQL values.
pub fn open(path: impl AsRef<std::path::Path>) -> Result<Connection, Error> {
    read::make_folder(path.as_ref());
    Connection::open_with_flags(path, connection_config()?)
}

/// Open an isolated in-memory DuckDB connection for conformance tests.
pub fn open_in_memory() -> Result<Connection, Error> {
    Connection::open_in_memory_with_flags(connection_config()?)
}

/// DuckDB searches the connection's temporary catalog before its default one,
/// so `main.x` would resolve to a temporary table named `x`. Durable tables are
/// therefore addressed through the default catalog explicitly.
fn durable_schema(connection: &Connection) -> Result<String, Error> {
    let catalog: String =
        connection.query_row("SELECT system.main.current_database()", [], |row| {
            row.get(0)
        })?;
    Ok(format!("{}.main", quote_identifier(&catalog)))
}

/// The control objects, with the time each was last written.
fn create_control_objects_sql(durable_schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {durable_schema}.clyote_control_objects (path VARCHAR PRIMARY KEY, generation BIGINT NOT NULL, bytes BLOB NOT NULL, updated_at TIMESTAMPTZ);"
    )
}

fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn duckdb_json_path(path: &[String]) -> Result<String, String> {
    if path.is_empty() || path.iter().any(|part| part.is_empty()) {
        return Err("primary_key_invalid".to_owned());
    }
    let mut result = String::from("$");
    for part in path {
        result.push('.');
        result.push_str(&quoted_path_part(part));
    }
    Ok(result)
}

/// One key of a JSON path, as DuckDB reads a quoted one: a backslash escapes only `"` and `\`,
/// and every other character, a control character too, stands for itself. JSON's own escapes,
/// such as `\t`, would be taken letter by letter and name another key.
fn quoted_path_part(part: &str) -> String {
    format!("\"{}\"", part.replace('\\', "\\\\").replace('"', "\\\""))
}

fn sql_literal(value: &str) -> String {
    value.replace('\'', "''")
}

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../tests/unit/extensions.rs"]
mod extension_tests;

#[cfg(test)]
#[path = "../tests/unit/streams.rs"]
mod stream_tests;
