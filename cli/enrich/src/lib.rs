//! The `clyote enrich` command surface: `clyote enrich validate`, `clyote enrich plan` and `clyote enrich run`. The
//! `clyote enrich` executable and `clyote enrich` both call [`run`](fn@run).
//!
//! `clyote enrich validate` is the offline check of a pipeline with an `enrich` stage. `clyote enrich plan` reads the
//! pipeline's input and prints what a run would call and cost, with nothing paid and nothing
//! written. `clyote enrich run` enriches the input rows and commits each output table through the shared
//! derived-output runner of `clyote-runtime`, the path `clyote-transform run` takes for its tables. The Vertex
//! adapter for the `clyote_enrich::Model` port is [`vertex`]; the result cache and the taxonomy locks live in
//! the destination's store ([`store`]).
//!
//! `clyote enrich status` lists the stage's batch jobs, the ledger's holds and the use of each total, reading only.
//!
//! `clyote enrich taxonomy propose` drafts a taxonomy from a sample of the texts a classification reads,
//! `clyote enrich taxonomy approve` turns an edited draft into the approved file, and `clyote enrich taxonomy drift`
//! drafts the next version when the `other` share of the stats of the runs ([`stats`]) passes its
//! threshold ([`taxonomy`]). The library reads the documents and the files they
//! name, hands them to `clyote-enrich-engine`, and reports what the engine found.

// A closed standard error is not a failure (`errln!`). Before every `mod`, so each has it.
macro_rules! eprintln {
    ($($arg:tt)*) => { clyote_core::errln!($($arg)*) };
}

mod app;
pub mod batch;
pub mod cache_prune;
pub mod chat;
pub mod cost;
pub mod describe;
pub mod documents;
pub mod enrich;
pub mod eval;
pub mod ledger;
pub mod limit_result;
pub mod limits;
mod local_paid;
pub mod metered;
pub mod models;
mod notice;
mod output;
pub mod plan;
pub mod plans;
mod progress;
mod reach;
mod refused;
pub mod run;
pub mod spend;
pub mod stats;
pub mod status;
pub mod store;
pub mod taxonomy;
mod telemetry;
mod types;
pub mod validate;
pub mod vertex;

pub use documents::register;

pub use app::run;
