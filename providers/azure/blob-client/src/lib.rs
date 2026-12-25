//! The Azure Blob Storage client: the object store's [`clyote_object_store::StorageClient`] over
//! the Blob service REST API. Requests go through the product's HTTP stack (`core/http`, rustls);
//! no Azure SDK is linked.
//!
//! The commit protocol's conditional writes map onto the service's conditional headers: a blob's
//! generation is its ETag (see [`generation`]). Authorization is one of three credentials
//! ([`BlobCredential`]): Shared Key, a shared access signature, or a Microsoft Entra ID token from
//! [`WorkloadIdentity`] or [`ManagedIdentity`].
//!
//! - `client`: the client and the port.
//! - `endpoint`: the account's public endpoint, or a custom loopback or private one.
//! - `credential`: the three credentials and the Entra ID token providers.
//! - `signing`, `generation`, `errors`, `xml`, `rest`: the parts the client is built from.
mod client;
mod credential;
mod endpoint;
mod errors;
mod generation;
mod rest;
mod signing;
mod xml;

pub use client::{AzureBlobClient, BLOCK_SIZE, BLOCK_THRESHOLD};
pub use credential::{BlobCredential, ManagedIdentity, TokenSource, WorkloadIdentity};
pub use endpoint::{AZURE_BLOB_DOMAINS, BlobEndpoint, is_loopback_host, valid_account_name};
pub use generation::{etag_of_generation, generation_of_etag};
