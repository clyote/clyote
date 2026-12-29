//! Clyote core: offline configuration validation, the native interpreter, and
//! the commit protocol. No transport or cloud dependencies.
//!
//! `adapters` holds the declarations of adapters a build leaves out, and the
//! `CLY-TYPE-NOT-COMPILED` diagnostic they produce.
//!
//! Configuration handling is split by concern, and every public item is
//! re-exported here at its `clyote_core::<name>` path:
//!
//! - `diagnostics`: the structured diagnostics validation reports.
//! - `document`: reading and parsing configuration documents, and their digests.
//! - `components`: the runtime component allowlist and per-component semantic rules.
//! - `validation`: source, pipeline, and destination configuration checks.
//! - `load`: `load_pipeline`, which yields a `ValidatedConfiguration`.
// A closed standard error is not a failure (`errln!`). Before every `mod`, so each has it.
macro_rules! eprintln {
    ($($arg:tt)*) => { crate::errln!($($arg)*) };
}

pub mod adapters;
pub mod attachments;
pub mod authoring;
pub mod calendar;
pub mod candidate;
mod clyote_template;
pub mod commit;
mod components;
pub mod config_versions;
pub mod cursor_notes;
pub mod date_partitioning;
pub mod dedup;
pub mod destinations;
pub mod diagnostic_registry;
mod diagnostics;
pub mod digest;
mod document;
pub mod documents;
pub mod downstream_trigger;
mod egress;
#[cfg(feature = "events")]
pub mod events;
pub mod execution;
mod expression;
mod extensions;
pub mod file_download;
pub mod files;
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzz_api;
mod hmac_sha2;
pub mod home;
mod ignored_streams;
mod insecure_http;
pub mod interval;
mod load;
pub mod maintenance;
mod manifest;
pub use manifest::check_record_templates;
pub mod mapping;
pub mod more_pages;
pub mod native_manifest;
pub mod notify;
pub mod object_failure;
pub mod official;
pub mod output_contract;
mod overlay;
pub mod parallel;
mod partial;
pub mod partition_retry;
pub mod postgres_contract;
pub mod product;
pub mod protect;
pub mod protobuf;
mod pycompat;
pub mod quality;
pub mod raw_names;
pub mod recording;
pub mod run_progress;
pub mod schema_drift;
mod secret_paths;
pub mod secrets;
mod security_hardening;
pub mod serve_auth;
pub mod serve_contract;
pub mod settings;
mod source_identity;
pub mod sources;
pub mod stderr;
mod stream_refusal;
pub mod streaming;
mod strict_json;
mod template_engine;
pub mod time;
pub mod transform;
mod validation;

pub use diagnostics::{Diagnostic, ValidationFailure};
pub use documents::{read_document_value, valid_document_id};
pub use egress::{
    EGRESS_ALLOW_HOSTS_FIELD, MAX_EGRESS_ALLOW_HOSTS, METADATA_NAMES, is_metadata_host,
    is_metadata_ip, parse_egress_host, pipeline_egress_allow_hosts,
    read_pipeline_egress_allow_hosts,
};
pub use insecure_http::{
    EXTRA_CA_FILE_FIELD, INSECURE_HTTP_HOSTS_FIELD, InsecureHttpHosts, MAX_INSECURE_HTTP_HOSTS,
    TransportSettings, read_pipeline_transport,
};
pub use load::{
    CommitGranularity, LoadPorts, LoadScope, ResolvedPipelineBlocks, SourceExecutionConfiguration,
    ValidatedConfiguration, ValidationReport, ValueRole, check_config_keys_declared,
    check_config_schema_closed, check_values, load_manifest_config_schema, load_pipeline,
    load_pipeline_for_source, load_pipeline_stream, load_pipeline_stream_for_source,
    load_pipeline_with_family, load_source_execution, load_source_execution_files_with_ports,
    load_source_execution_with_ports, load_source_read_files_with_ports,
    load_source_read_with_ports, load_stage, missing_sign_in_values, read_pipeline_limits,
    read_pipeline_source, read_stage_limits, resolve_pipeline_blocks, selected_stream_label,
    stage_reads_in_place,
};
pub use load::{
    StageInput, TablePlanner, planned_table_schema, register_table_planner, stage_inputs,
};
pub use partial::{IgnoredCause, IgnoredKind, IgnoredStream, IgnoredStreams};
pub use secret_paths::spec_secret_paths;
pub use validation::nearest as nearest_name;

pub(crate) use components::SUPPORTED_COMPONENTS;
pub use diagnostics::{
    EXPLAIN_COMMAND, diagnostic, dynamic_message, explain_line as diagnostic_explain_line,
    hint_lines as diagnostic_hint_lines, stderr_text as diagnostic_stderr_text,
    stderr_text_of_lines as diagnostic_stderr_text_of_lines, text_line as diagnostic_text_line,
    word_stderr_for_people,
};
pub use document::parse_config_yaml;
pub use strict_json::{parse_strict_json, parse_written_json};
pub(crate) use validation::resolve_local_ref;
#[cfg(test)]
pub(crate) use validation::validate_configs;
pub use validation::{StreamDescriptor, source_holds_literal_credential, stream_descriptor};

pub use overlay::{
    ManifestAdaptation, ManifestPolicy, OverlayMetadata, apply_manifest_overlay, overlay_metadata,
    register_manifest_adaptation,
};

// The pipeline fixture is shared with the other crates' tests by path, and names this crate
// as they do.
#[cfg(test)]
extern crate self as clyote_core;
#[cfg(test)]
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

#[cfg(feature = "otel")]
pub mod telemetry;
