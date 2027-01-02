//! The one integration test executable of package `clyote`. Cargo links a separate executable for every file
//! in `tests/`, so the files that can share a process are declared here instead (`autotests = false` in
//! Cargo.toml stops Cargo from building them one by one).
//!
//! To add a test file, put it in `tests/` and declare it below with a `#[path]` line, in file-name order.
//! A file that needs a feature the build may leave out gates itself with `#![cfg(...)]` at its top; the
//! ones Cargo.toml used to list with `required-features` are gated here instead. A file that must not
//! share a process (it reads or sets environment variables, asserts a time limit, registers adapters in
//! the process-wide registries, or a script runs it with `--test <name>`) stays its own executable: give
//! it a `[[test]]` table in Cargo.toml with a `# standalone:` comment.
//! `test_layout.rs` fails when a file is declared in neither place.

// Merged files load the same helper (support/native.rs, support/document_args.rs) through their `mod`
// line, as they did when each file was its own crate; clippy::duplicate_mod would flag each repeat.
#![allow(clippy::duplicate_mod)]

#[path = "auth_easy.rs"]
mod auth_easy;
#[path = "commands_by_noun.rs"]
mod commands_by_noun;
#[path = "companion_forwarding.rs"]
mod companion_forwarding;
#[path = "config_location.rs"]
mod config_location;
#[path = "deployment_contract.rs"]
mod deployment_contract;
#[path = "destination_refusals.rs"]
mod destination_refusals;
#[path = "dockerfile_pins.rs"]
mod dockerfile_pins;
#[path = "docs_index.rs"]
mod docs_index;
#[path = "documentation_blocks.rs"]
mod documentation_blocks;
#[path = "documented_facts.rs"]
mod documented_facts;
#[path = "duckdb_example_validate.rs"]
mod duckdb_example_validate;
#[path = "duckdb_relative_path.rs"]
mod duckdb_relative_path;
#[path = "emulator_scripts_count.rs"]
mod emulator_scripts_count;
#[path = "evidence_page.rs"]
mod evidence_page;
#[path = "examples_validate.rs"]
mod examples_validate;
#[path = "exit_code_matrix.rs"]
mod exit_code_matrix;
#[path = "exit_codes.rs"]
mod exit_codes;
#[path = "experimental_destination_notice.rs"]
mod experimental_destination_notice;
#[path = "failure_streams.rs"]
mod failure_streams;
#[path = "features.rs"]
mod features;
#[path = "files_source_cli.rs"]
mod files_source_cli;
#[path = "first_answers.rs"]
mod first_answers;
#[path = "help.rs"]
mod help;
#[path = "http_manifest_features.rs"]
mod http_manifest_features;
#[path = "insecure_http.rs"]
mod insecure_http;
#[path = "inspect_run_progress.rs"]
mod inspect_run_progress;
#[path = "large_table_duckdb.rs"]
mod large_table_duckdb;
#[path = "limits_in_pipeline.rs"]
mod limits_in_pipeline;
#[path = "log_level.rs"]
mod log_level;
#[path = "manifest.rs"]
mod manifest;
#[path = "manifest_bootstrap.rs"]
mod manifest_bootstrap;
#[path = "manifest_create.rs"]
mod manifest_create;
#[path = "manifest_import_openapi.rs"]
mod manifest_import_openapi;
#[path = "manifest_read.rs"]
mod manifest_read;
#[path = "native_manifest_e2e.rs"]
mod native_manifest_e2e;
// `otlp.rs` declares a module `otlp` itself; a module of the same name
// inside it would trip `clippy::module_inception`, so this one is named differently.
#[path = "child_processes.rs"]
mod child_processes;
#[path = "clyote_view_dedup.rs"]
mod clyote_view_dedup;
#[path = "deploy_examples.rs"]
mod deploy_examples;
#[path = "notify_local.rs"]
mod notify_local;
#[path = "official_sources.rs"]
mod official_sources;
#[path = "otlp.rs"]
mod otlp_tests;
#[path = "packaging.rs"]
mod packaging;
#[path = "pipeline_add.rs"]
mod pipeline_add;
#[path = "pipeline_alone.rs"]
mod pipeline_alone;
#[path = "pipeline_create.rs"]
mod pipeline_create;
#[path = "pipeline_document_identity.rs"]
mod pipeline_document_identity;
#[path = "protect_local.rs"]
mod protect_local;
#[path = "raw_files_destinations.rs"]
mod raw_files_destinations;
#[path = "raw_files_orphans.rs"]
mod raw_files_orphans;
#[path = "raw_files_run.rs"]
mod raw_files_run;
#[path = "record_as_duckdb.rs"]
mod record_as_duckdb;
#[path = "record_as_local.rs"]
mod record_as_local;
#[path = "release_image.rs"]
mod release_image;
#[path = "repair_async_job.rs"]
mod repair_async_job;
#[path = "repair_stream_shapes.rs"]
mod repair_stream_shapes;
#[path = "repository_hygiene.rs"]
mod repository_hygiene;
#[path = "sample_shows_rows.rs"]
mod sample_shows_rows;
#[path = "samples.rs"]
mod samples;
#[path = "samples_source.rs"]
mod samples_source;
#[path = "schema_drift_local.rs"]
mod schema_drift_local;
#[path = "select.rs"]
mod select;
#[path = "serve_multi.rs"]
mod serve_multi;
#[path = "serve_otlp.rs"]
mod serve_otlp;
#[path = "serve_readiness.rs"]
mod serve_readiness;
#[path = "serve_token_digest.rs"]
mod serve_token_digest;
#[path = "serve_work_left.rs"]
mod serve_work_left;
#[path = "show_refuses.rs"]
mod show_refuses;
#[path = "sigterm_exit.rs"]
mod sigterm_exit;
#[path = "source_pull.rs"]
mod source_pull;
#[path = "stream_turns_bigquery.rs"]
mod stream_turns_bigquery;
#[path = "test_layout.rs"]
mod test_layout;
#[path = "toolchain_agreement.rs"]
mod toolchain_agreement;
#[path = "transform_block.rs"]
mod transform_block;
#[path = "usage_exit.rs"]
mod usage_exit;
#[path = "validate_words.rs"]
mod validate_words;
// `vocabulary.rs` declares a module `vocabulary` itself; a module of the same name
// inside it would trip `clippy::module_inception`, so this one is named differently.
#[path = "vocabulary.rs"]
mod vocabulary_tests;
#[path = "workflow_policy.rs"]
mod workflow_policy;
