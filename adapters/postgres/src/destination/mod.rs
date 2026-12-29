//! The PostgreSQL destination: `type: postgres` writes a run's records into tables of a target
//! schema, and publishes the rows, the cursor and the control state in one transaction.
//!
//! Layout, in the order a run uses it:
//!
//! * [`config`]: the destination document, its validation, and the registration;
//! * `reader`: the committed tables read for `query` and `export`, over one read-only snapshot;
//! * `control`: the pipeline, the control table and the transaction-bound control port;
//! * `block_control`: the same table as the `control` location of another destination;
//! * `run_views`: the SQL views of the runs beside that table;
//! * `sink`: page-bounded staging with `COPY` into session-local tables;
//! * `ddl`: creating and widening the stream tables;
//! * `publish`: the publication transaction and the decision after a lost commit answer;
//! * `run`: lease, extraction and publication under the shared coordinator;
//! * `refusal`: the registered diagnostic of every refusal, noted for the command that prints it.
//!
//! `types` and `sql` hold the column mapping, the `COPY` text encoding and every statement the
//! destination sends; nothing else builds SQL.
mod block_control;
mod config;
mod config_store;
mod control;
mod ddl;
mod publish;
mod reader;
mod receipt;
mod refusal;
mod run;
mod run_views;
mod runtime;
mod sink;
mod sql;
mod types;

pub use config::{
    COMMIT_PREFIX, DestinationConfig, LoadedPostgresDestination, PostgresDestinationContract,
    destination_config, register_destination,
};
pub use config_store::PgConfigStore;
pub use control::{OpenError, PgControlStore};
pub use publish::Attempt;
pub use receipt::{
    PostgresCommitRecord, PostgresPublishReceipt, PostgresTerminalRecords, PublishedStream,
};
pub use run::{postgres_run_lease_policy, run_postgres_with_ports};
pub use runtime::PostgresRuntime;
pub use sink::{PostgresRecordSink, StagedRun};
