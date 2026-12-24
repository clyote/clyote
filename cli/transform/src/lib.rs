//! The `clyote-transform` command surface ([`run`](fn@run), which the `clyote-transform` executable and
//! `clyote-transform` call): `clyote-transform run` (the production command over GCS), `clyote-transform develop`
//! (one SQL file over a local Parquet file) and `clyote-transform validate` (the offline check of a transform
//! pipeline and its SQL).
//!
//! `clyote-transform run` applies a pipeline's `transform` block to what Clyote committed. It reads the
//! origin pipeline's view in GCS through the `clyote-view` source, runs one SQL file per output
//! table with `clyote-transform`, and writes each output table to the pipeline's destination through the same commit
//! protocol `clyote run` uses. The extract-and-load runtime never links this crate, and this crate never
//! links the extract-and-load runtime (the `clyote` package), pulling
//! `clyote-http` only behind its opt-in `events` or `iceberg-rest` features.

// A closed standard error is not a failure (`errln!`). Before every `mod`, so each has it.
macro_rules! eprintln {
    ($($arg:tt)*) => { clyote_core::errln!($($arg)*) };
}

mod app;
pub mod command;
pub mod describe;
pub mod develop;
pub mod query;
pub mod runner;
pub mod sample;
pub mod serve;
pub mod telemetry;
pub mod transform;
pub mod validate;

pub use app::run;
