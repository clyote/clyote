//! One module per `clyote` command, plus the input selection and adapter
//! constructors several commands share.
pub(crate) mod assets;
pub(crate) mod cancellation;
pub(crate) mod companion;
pub(crate) mod composition;
mod config_dir;
mod config_snapshot;
mod credential_log;
pub(crate) mod destination;
pub(crate) mod discover;
pub(crate) mod execute;
pub(crate) mod explain;
pub(crate) mod help;
pub(crate) mod iceberg_maintenance;
mod insecure_transport;
pub(crate) mod inspect;
pub(crate) mod manifest;
pub(crate) mod open;
pub(crate) mod pipeline;
pub(crate) use clyote_runtime::{limits, log, panic_hook, resources};
#[cfg(all(test, feature = "gcs"))]
#[path = "../../tests/unit/commands/parent_snapshot.rs"]
#[cfg_attr(not(all(feature = "http", feature = "gcs")), allow(dead_code))]
mod parent_snapshot;
pub(crate) mod quality;
pub(crate) mod read;
mod read_sink;
mod recording;
pub(crate) mod repair;
pub(crate) mod run;
pub(crate) mod schema_validation;
pub(crate) mod serve;
pub(crate) mod serve_token_digest;
pub(crate) mod source;
mod source_failure;
pub(crate) mod source_index;
#[cfg(feature = "http")]
mod source_pull;
pub(crate) mod state;
pub(crate) mod state_show;
pub(crate) mod status;
pub(crate) mod telemetry;
pub(crate) mod validate;
pub(crate) mod values;
pub(crate) mod webhook;

#[cfg(test)]
#[path = "../../tests/unit/commands/tests.rs"]
mod tests;

use std::path::Path;

/// Refuses a removed command: the arguments are not read, the exit code is 2, and the line names
/// the command that replaces it.
pub(crate) fn moved(name: &str, replacement: &str) -> std::process::ExitCode {
    eprintln!("CLY-COMMAND-MOVED: {name} moved to {replacement}");
    std::process::ExitCode::from(clyote_runtime::exit::EXIT_NOT_STARTED)
}

use clyote_core::execution::ExecutionError;
pub(crate) use clyote_runtime::invocation::{
    configured_pipeline_digest, pipeline_digest_matches, valid_idempotency_key,
};

/// The Pipeline document a command was given, resolved: a bare selector names a document in
/// the configuration directory, so every command resolves it the same way before the core loads
/// it. A command without one is refused before any effect.
fn selected_pipeline(
    pipeline: Option<&Path>,
) -> Result<std::path::PathBuf, clyote_core::ValidationFailure> {
    clyote_runtime::load::required_pipeline(pipeline).map(config_dir::resolve_pipeline)
}

/// Load the pipeline offline, every declared stream compiled.
pub(crate) fn load_pipeline(
    pipeline: Option<&Path>,
) -> Result<clyote_core::ValidatedConfiguration, clyote_core::ValidationFailure> {
    let pipeline = selected_pipeline(pipeline)?;
    crate::register_for_validation()?;
    clyote_runtime::load::load_pipeline(Some(&pipeline), || {})
}

/// [`load_pipeline`] for source-only commands (`validate`, `pipeline create`): a Pipeline
/// without a `destination` block loads its source side alone.
pub(crate) fn load_pipeline_for_source(
    pipeline: Option<&Path>,
) -> Result<clyote_core::ValidatedConfiguration, clyote_core::ValidationFailure> {
    let pipeline = selected_pipeline(pipeline)?;
    crate::register_for_validation()?;
    clyote_core::load_pipeline_for_source(&pipeline, clyote_core::LoadScope::All, None)
}

/// `validate`, `run` and `serve` refuse a pipeline whose `transform` or `enrich` stage reads its
/// source as it is (a `view` or `files` source, so the pipeline extracts nothing).
/// Clyote does not transform or enrich: a `transform` stage belongs to `clyote transform`, and `clyote transform run --stage` runs
/// it; an `enrich` stage belongs to `clyote enrich`, and `clyote enrich run --stage` runs it. A pipeline that
/// extracts keeps its stages beside the extraction, which `clyote run` runs alone.
/// The refusal comes before any source or commit effect, from the one reading of the pipeline the
/// core's `pipeline_document` gives, so the three commands refuse the same configurations. A
/// command that never runs a pipeline (`state`, `read`, `discover`, ...) does not call this. A
/// serve project reads an entry with a transform stage before this check and runs it as a
/// `clyote transform run --stage` child instead (`serve::clyote transform`); it still refuses an `enrich` stage here. A
/// stage the core refuses for its own reason (an invalid stage) surfaces from the load first.
pub(crate) fn check_transform(
    loaded: &clyote_core::ValidatedConfiguration,
) -> Result<(), clyote_core::ValidationFailure> {
    let pipeline = clyote_core::transform::pipeline_document(&loaded.pipeline_bytes);
    let has = |key: &str| {
        pipeline
            .as_ref()
            .is_some_and(|pipeline| pipeline.get(key).is_some())
    };
    if has("enrich") {
        return Err(clyote_core::ValidationFailure(vec![
            clyote_core::Diagnostic {
                code: "CLY-ENRICH-NOT-IN-CLYOTE",
                document: "pipeline",
                path: "/enrich".to_owned(),
                message: ENRICH_NOT_IN_CLYOTE_MESSAGE,
                http_error: None,
            },
        ]));
    }
    if has("transform") {
        return Err(clyote_core::ValidationFailure(vec![
            clyote_core::Diagnostic {
                code: "CLY-TRANSFORM-NOT-IN-CLYOTE",
                document: "pipeline",
                path: "/transform".to_owned(),
                message: NOT_IN_CLYOTE_MESSAGE,
                http_error: None,
            },
        ]));
    }
    Ok(())
}

/// The message of `CLY-ENRICH-NOT-IN-CLYOTE`.
const ENRICH_NOT_IN_CLYOTE_MESSAGE: &str = "Clyote does not enrich. A pipeline with an enrich stage on a view or files source is run by `clyote enrich run --stage`, and the origin pipeline it reads is run by `clyote run`.";

/// The message of `CLY-TRANSFORM-NOT-IN-CLYOTE`.
const NOT_IN_CLYOTE_MESSAGE: &str = "Clyote does not transform. A pipeline with a transform stage on a view or files source is run by `clyote transform run --stage`, and the origin pipeline it reads is run by `clyote run`.";

/// Load the full configuration and check linked adapters for maintenance.
#[cfg(feature = "iceberg-rest")]
pub(crate) fn load_executable_pipeline(
    pipeline: Option<&Path>,
) -> Result<clyote_core::ValidatedConfiguration, clyote_core::ValidationFailure> {
    let loaded = load_pipeline(pipeline)?;
    clyote_runtime::load::require_compiled_adapters_for_source(
        loaded.plan.source_type(),
        &loaded.destination_type,
    )?;
    Ok(loaded)
}

/// Load the execution preflight: offline, the selected streams compiled.
pub(crate) fn load_selected_pipeline(
    pipeline: Option<&Path>,
) -> Result<clyote_core::ValidatedConfiguration, clyote_core::ValidationFailure> {
    load_selected_pipeline_stream(pipeline, None)
}

/// [`load_selected_pipeline`] with the selection narrowed to `stream` when one is named.
pub(crate) fn load_selected_pipeline_stream(
    pipeline: Option<&Path>,
    stream: Option<&str>,
) -> Result<clyote_core::ValidatedConfiguration, clyote_core::ValidationFailure> {
    crate::register_for_validation()?;
    let pipeline = selected_pipeline(pipeline)?;
    let loaded = match stream {
        Some(stream) => clyote_core::load_pipeline_stream(
            &pipeline,
            clyote_core::LoadScope::Selected,
            None,
            stream,
        )?,
        None => clyote_core::load_pipeline(&pipeline, clyote_core::LoadScope::Selected, None)?,
    };
    clyote_runtime::load::require_compiled_adapters_for_source(
        loaded.plan.source_type(),
        &loaded.destination_type,
    )?;
    Ok(loaded)
}

/// Load an executable pipeline with the caller's ports, with the selection narrowed to `stream` when
/// one is named. Dynamic HTTP component resolution runs only after the core's complete offline preflight.
pub(crate) fn load_executable_stream_with_ports(
    pipeline: Option<&Path>,
    stream: Option<&str>,
    scope: clyote_core::LoadScope,
    http: &mut dyn clyote_core::execution::HttpPort,
    secrets: &mut dyn clyote_core::execution::SecretPort,
    clock: &mut dyn clyote_core::execution::Clock,
    limits: &clyote_core::execution::Limits,
) -> Result<clyote_core::ValidatedConfiguration, clyote_core::ValidationFailure> {
    let pipeline = selected_pipeline(pipeline)?;
    crate::register_for_validation()?;
    let ports = Some(clyote_core::LoadPorts {
        http,
        secrets,
        clock,
        limits,
    });
    let loaded = match stream {
        Some(stream) => clyote_core::load_pipeline_stream(&pipeline, scope, ports, stream)?,
        None => clyote_core::load_pipeline(&pipeline, scope, ports)?,
    };
    clyote_runtime::load::require_compiled_adapters_for_source(
        loaded.plan.source_type(),
        &loaded.destination_type,
    )?;
    Ok(loaded)
}

/// [`load_executable_stream_with_ports`] for source-only commands (`read`, `discover`,
/// `check`, `dry-run`): a Pipeline without a `destination` block loads its source side alone.
pub(crate) fn load_executable_source_pipeline_with_ports(
    pipeline: Option<&Path>,
    scope: clyote_core::LoadScope,
    http: &mut dyn clyote_core::execution::HttpPort,
    secrets: &mut dyn clyote_core::execution::SecretPort,
    clock: &mut dyn clyote_core::execution::Clock,
    limits: &clyote_core::execution::Limits,
) -> Result<clyote_core::ValidatedConfiguration, clyote_core::ValidationFailure> {
    let pipeline = selected_pipeline(pipeline)?;
    crate::register_for_validation()?;
    let mut loaded = clyote_core::load_pipeline_for_source(
        &pipeline,
        scope,
        Some(clyote_core::LoadPorts {
            http,
            secrets,
            clock,
            limits,
        }),
    )?;
    if loaded.destination_type.is_empty() {
        if loaded.plan.source_type() == clyote_core::sources::SourceType::API.as_str()
            && let Some(message) = clyote_core::adapters::source_not_compiled()
        {
            return Err(clyote_core::ValidationFailure(vec![
                clyote_core::adapters::not_compiled_diagnostic("source", "", message),
            ]));
        }
    } else {
        clyote_runtime::load::require_compiled_adapters_for_source(
            loaded.plan.source_type(),
            &loaded.destination_type,
        )?;
    }
    // The commands that load here are covered by the process telemetry alone, so their source
    // requests are counted on its meter like a run's (`clyote.http.*`). Nothing without an exporter.
    if let Some(observer) = telemetry::process_request_observer(&loaded.pipeline_id) {
        loaded.plan.set_request_observer(Some(observer));
    }
    Ok(loaded)
}

/// A destination's control bucket is invalid for its run state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ControlBucketInvalid;

/// The control bucket that keeps a run's state when the destination does not
/// keep it in its own bucket: the runtime of the destination type answers, and
/// a type with no runtime in this build fails closed.
/// Whether a destination type keeps its commit control records in Cloud Storage: `gcs`, and
/// `bigquery`, whose control records are Cloud Storage objects by design.
#[cfg(any(feature = "cloud-control", test))]
pub(crate) fn keeps_control_in_cloud_storage(destination_type: &str) -> bool {
    matches!(destination_type, "gcs" | "bigquery")
}

/// The refusal for a destination type a command does not support. The output names the type, so
/// the operator can tell which document to change.
pub(crate) fn destination_type_refusal(destination_type: &str) -> serde_json::Value {
    serde_json::json!({
        "code": clyote_core::destinations::OPERATION_UNSUPPORTED,
        "destination_type": destination_type,
    })
}

pub(crate) fn destination_control_bucket(
    destination_type: &str,
    configured: Option<String>,
) -> Result<Option<String>, ControlBucketInvalid> {
    let runtime =
        clyote_core::destinations::runtime(destination_type).ok_or(ControlBucketInvalid)?;
    runtime
        .control_bucket(configured)
        .map_err(|_| ControlBucketInvalid)
}

/// The largest PEM file `extra_ca_file` may name: a bundle of certificates, never a key store.
#[cfg(feature = "http")]
const MAX_EXTRA_CA_FILE_BYTES: u64 = 1024 * 1024;

/// The client declarative sources run on, built from the pipeline's transport settings: the
/// destinations its `network.allow_hosts` names (see [`egress_policy`] for what a build checks),
/// the hosts its `insecure_http_hosts` lists for plain HTTP, and the trust roots its
/// `extra_ca_file` adds to the platform's. This is the only place a source client is given its
/// settings. No setting turns certificate verification off.
///
/// The settings are read before the pipeline loads, so the client exists before the first
/// dynamic resolver request. An `extra_ca_file` that cannot be read, or holds no certificate,
/// fails here as `Configuration`, before any request.
#[cfg(feature = "http")]
pub(crate) fn source_client(
    settings: clyote_core::TransportSettings,
) -> Result<clyote_http::HttpsClient, ExecutionError> {
    let clyote_core::TransportSettings {
        egress_allow_hosts,
        insecure_http_hosts,
        extra_ca_file,
        pipeline_sha256: _,
    } = settings;
    let mut client_settings = match std::env::var_os(clyote_core::product::env::TEST_CA_CERT) {
        Some(path) => {
            // The test hook trusts one extra root and checks no destination, as it always has. A
            // release build refuses it.
            #[cfg(debug_assertions)]
            {
                let certificate = std::fs::read(path).map_err(|_| ExecutionError::Http)?;
                clyote_http::ClientSettings::new(clyote_http::EgressPolicy::permissive())
                    .extra_ca_pem(&certificate)
                    .map_err(|_| ExecutionError::Http)?
            }
            #[cfg(not(debug_assertions))]
            {
                let _ = path;
                return Err(ExecutionError::Http);
            }
        }
        None => clyote_http::ClientSettings::new(current_egress_policy(egress_allow_hosts)),
    }
    .insecure_http_hosts(insecure_http_hosts);
    if let Some(path) = extra_ca_file {
        client_settings = client_settings.extra_ca_pem(&read_extra_ca_file(&path)?)?;
    }
    clyote_http::HttpsClient::with_settings(client_settings)
}

/// The bytes of an `extra_ca_file`: a regular file of at most 1 MiB. Any failure is
/// `Configuration`, and its text names no path.
#[cfg(feature = "http")]
fn read_extra_ca_file(path: &std::path::Path) -> Result<Vec<u8>, ExecutionError> {
    use std::io::Read;
    // Opening a FIFO blocks until a writer appears, so the type is checked before the open.
    if !std::fs::metadata(path)
        .map_err(|_| ExecutionError::Configuration)?
        .is_file()
    {
        return Err(ExecutionError::Configuration);
    }
    let file = std::fs::File::open(path).map_err(|_| ExecutionError::Configuration)?;
    // The handle is checked again: the path may have changed between the two calls.
    if !file
        .metadata()
        .map_err(|_| ExecutionError::Configuration)?
        .is_file()
    {
        return Err(ExecutionError::Configuration);
    }
    let mut bytes = Vec::new();
    file.take(MAX_EXTRA_CA_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ExecutionError::Configuration)?;
    if bytes.len() as u64 > MAX_EXTRA_CA_FILE_BYTES {
        return Err(ExecutionError::Configuration);
    }
    Ok(bytes)
}

#[cfg(feature = "http")]
pub(super) use clyote_http::current_egress_policy;
#[cfg(all(feature = "http", test))]
use clyote_http::egress_policy;

/// An HTTP port that cannot exist: a build without the `http` feature has no
/// source transport. Validation and [`load_executable_stream_with_ports`] reject
/// such a build before any command reaches [`source_client`].
#[cfg(not(feature = "http"))]
pub(crate) struct NoHttpTransport;

#[cfg(not(feature = "http"))]
impl clyote_core::execution::HttpPort for NoHttpTransport {
    fn send(
        &mut self,
        _: &clyote_core::execution::HttpRequest,
        _: usize,
        _: std::time::Duration,
    ) -> Result<clyote_core::execution::HttpResponse, ExecutionError> {
        Err(ExecutionError::Http)
    }
}

/// Supplies a transport that cannot be called, for the test that checks offline
/// adapter validation reports a missing feature before any transport use.
#[cfg(all(test, not(feature = "http")))]
pub(crate) fn https_client() -> Result<NoHttpTransport, ExecutionError> {
    Ok(NoHttpTransport)
}

/// The no-`http` counterpart of [`source_client`]: the same transport, which cannot be called.
#[cfg(not(feature = "http"))]
pub(crate) fn source_client(
    _: clyote_core::TransportSettings,
) -> Result<NoHttpTransport, ExecutionError> {
    Ok(NoHttpTransport)
}

#[cfg(all(test, unix, feature = "http"))]
#[path = "../../tests/unit/commands/extra_ca_file_tests.rs"]
mod extra_ca_file_tests;
