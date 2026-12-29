//! Shared runtime plumbing and post-commit publication for the `clyote` and `clyote-transform` binaries.
//!
//! Both tools execute runs against Clyote's commit protocol, enforce identical limits and resource
//! envelopes, emit the same structured stderr events, and publish post-commit outputs (flat parts
//! for external tables, Iceberg table snapshots and Pub/Sub domain events).

/// Compatibility re-export of the commit protocol still owned by `clyote-core`.
pub use clyote_core::commit as commit_protocol;

/// Whether `clyote-runtime` was compiled with Pub/Sub domain event publication (`events` feature).
pub const EVENTS_COMPILED: bool = cfg!(feature = "events");
/// Whether `clyote-runtime` was compiled with Iceberg field ID and snapshot publication (`iceberg-rest` feature).
pub const ICEBERG_COMPILED: bool = cfg!(feature = "iceberg-rest");

/// Whether `destination` keeps its rows in tables of an open table format, which are created
/// with the columns the output declares.
#[must_use]
pub fn writes_open_tables(destination: &serde_json::Value) -> bool {
    destination.get("table").and_then(serde_json::Value::as_str) == Some("iceberg")
}

// A closed standard error is not a failure (`errln!`). Before every `mod`, so each has it.
macro_rules! eprintln {
    ($($arg:tt)*) => { clyote_core::errln!($($arg)*) };
}
macro_rules! eprint {
    ($($arg:tt)*) => { clyote_core::err!($($arg)*) };
}

pub mod budget;
pub mod cancellation;
pub mod cli;
pub mod cloud_execution;
pub mod companion;
pub mod composition;
pub mod config_location;
pub mod consent;
#[cfg(feature = "derived")]
pub mod derived;
pub mod dotenv_note;
#[cfg(feature = "events")]
pub mod events;
pub mod exit;
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
pub mod flat_parts;
pub mod grammar;
pub mod help;
#[cfg(feature = "iceberg-rest")]
pub mod iceberg_publication;
pub mod invocation;
pub mod limits;
pub mod load;
pub mod log;
pub mod needed_secrets;
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
pub mod object;
pub mod panic_hook;
pub mod pipeline_arg;
pub mod progress;
pub mod renamed;
pub mod resources;
pub mod result;
pub mod samples;
pub mod source_names;
pub mod suggest;
pub mod table;
pub mod table_names;
pub mod telemetry;
pub mod view;

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;
