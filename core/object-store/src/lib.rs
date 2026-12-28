//! The object store shared by the object destinations: the [`StorageClient`] port every provider
//! implements, and [`ObjectStore`], the control store and output object store over it. The commit
//! protocol relies on the port's conditional writes, which each provider maps onto its own
//! generations or ETags. A provider crate supplies only its client.
//!
//! - `client`: the port.
//! - `store`: the generic store and the staging collection.
//! - `flat_parts`: the publication of `layout: flat_parts`, over any store that can copy an object
//!   create-only.
//! - `unreadable_etag`: the log line for an ETag a provider refuses as a generation.
mod client;
pub mod flat_parts;
mod store;
mod unreadable_etag;
pub mod xml;

pub use client::{ListingFailure, ReadDenied, StorageClient};
pub use store::{
    ObjectStore, PIPELINE_NOT_FOUND, PipelineLookup, StagingGarbage, StagingGcOptions,
    require_pipeline,
};
pub use unreadable_etag::log_unreadable_etag;
