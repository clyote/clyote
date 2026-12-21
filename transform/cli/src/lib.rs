//! The `clyote-transform` binary's library: `clyote-transform run` (the production command over GCS), `clyote-transform develop`
//! (one SQL file over a local Parquet file) and `clyote-transform validate` (the offline check of a transform
//! pipeline and its SQL).
//!
//! `clyote-transform run` applies a pipeline's `transform` block to what Clyote committed. It reads the
//! origin pipeline's view in GCS through the `clyote-view` source, runs one SQL file per output
//! table with Clyote Transform, and writes each output table to the GCS destination through the same commit
//! protocol `clyote run` uses. The `clyote` binary never embeds this crate, and this crate never
//! links the extract-and-load runtime (the `clyote` package), pulling
//! `clyote-http` only behind its opt-in `events` or `iceberg-rest` features.

pub mod command;
pub mod describe;
pub mod develop;
pub mod runner;
pub mod serve;
pub mod telemetry;
pub mod transform;
pub mod validate;
