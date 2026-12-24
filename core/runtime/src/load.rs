//! Shared pipeline loading (offline and with ports) plus compiled-adapter checks for the
//! `clyote` and `clyote-transform` binaries.
use std::path::Path;

use clyote_core::execution::{Clock, HttpPort, Limits, SecretPort};
use clyote_core::{LoadPorts, LoadScope, ValidatedConfiguration, ValidationFailure};

/// The Pipeline document a command was given. A command without one is refused before any
/// effect.
pub fn required_pipeline(pipeline: Option<&Path>) -> Result<&Path, ValidationFailure> {
    pipeline.ok_or_else(|| {
        ValidationFailure(vec![clyote_core::diagnostic(
            "CLY-CLI-PIPELINE-REQUIRED",
            "pipeline",
            "",
            crate::pipeline_arg::required_message(&crate::pipeline_arg::Places::of_process()),
        )])
    })
}

/// Registers via `register` and loads the Pipeline document, with the Source and Destination
/// documents it links, offline (no network or secret fetches).
pub fn load_pipeline(
    pipeline: Option<&Path>,
    register: impl FnOnce(),
) -> Result<ValidatedConfiguration, ValidationFailure> {
    register();
    clyote_core::load_pipeline(required_pipeline(pipeline)?, LoadScope::All, None)
}

/// Registers via `register`, loads the pipeline with caller-supplied ports for dynamic HTTP
/// components, and ensures the destination (and source, if compiled) adapters are present.
pub fn load_executable_pipeline(
    pipeline: Option<&Path>,
    scope: LoadScope,
    http: &mut dyn HttpPort,
    secrets: &mut dyn SecretPort,
    clock: &mut dyn Clock,
    limits: &Limits,
    register: impl FnOnce(),
) -> Result<ValidatedConfiguration, ValidationFailure> {
    load_executable_stream(
        pipeline, scope, None, http, secrets, clock, limits, register,
    )
}

/// [`load_executable_pipeline`], with the pipeline's selection narrowed to `stream` when one is
/// named (see `clyote_core::load_pipeline_stream`).
#[allow(clippy::too_many_arguments)]
pub fn load_executable_stream(
    pipeline: Option<&Path>,
    scope: LoadScope,
    stream: Option<&str>,
    http: &mut dyn HttpPort,
    secrets: &mut dyn SecretPort,
    clock: &mut dyn Clock,
    limits: &Limits,
    register: impl FnOnce(),
) -> Result<ValidatedConfiguration, ValidationFailure> {
    register();
    let path = required_pipeline(pipeline)?;
    let ports = Some(LoadPorts {
        http,
        secrets,
        clock,
        limits,
    });
    let loaded = match stream {
        Some(stream) => clyote_core::load_pipeline_stream(path, scope, ports, stream)?,
        None => clyote_core::load_pipeline(path, scope, ports)?,
    };
    require_compiled_adapters_for_source(loaded.plan.source_type(), &loaded.destination_type)?;
    Ok(loaded)
}

/// Registers via `register` and loads the stage `stage` of `tool` (the only one when none is named)
/// of the Pipeline document, offline: the configuration the tool's companion reads.
pub fn load_stage(
    pipeline: Option<&Path>,
    tool: clyote_core::transform::Tool,
    stage: Option<&str>,
    register: impl FnOnce(),
) -> Result<ValidatedConfiguration, ValidationFailure> {
    register();
    clyote_core::load_stage(required_pipeline(pipeline)?, tool, stage)
}

/// The ids of the stages of `tool` that the Pipeline document holds, in the order of the document.
/// Empty when it holds none, and when the document cannot be read: the load that follows reports
/// that.
#[must_use]
pub fn stage_ids(pipeline: Option<&Path>, tool: clyote_core::transform::Tool) -> Vec<String> {
    let Ok(path) = required_pipeline(pipeline) else {
        return Vec::new();
    };
    let Some(document) = clyote_core::candidate::read(path)
        .ok()
        .and_then(|bytes| clyote_core::transform::pipeline_document(&bytes))
    else {
        return Vec::new();
    };
    clyote_core::transform::stages(&document, tool)
        .into_iter()
        .map(|entry| entry.id.to_owned())
        .collect()
}

/// [`load_stage`] for a run: it also checks that the build compiles the stage's destination
/// adapter. A stage's source is its own committed view or a `view` or `files` source, so no port
/// resolves anything while it loads.
pub fn load_executable_stage(
    pipeline: Option<&Path>,
    tool: clyote_core::transform::Tool,
    stage: Option<&str>,
    register: impl FnOnce(),
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let loaded = load_stage(pipeline, tool, stage, register)?;
    require_compiled_adapters_for_source(loaded.plan.source_type(), &loaded.destination_type)?;
    Ok(loaded)
}

/// Not-compiled diagnostics for the declarative source adapter and `destination_type`, when this
/// build left either out.
pub fn require_compiled_adapters(destination_type: &str) -> Result<(), ValidationFailure> {
    require_compiled_adapters_for_source(
        clyote_core::sources::SourceType::API.as_str(),
        destination_type,
    )
}

/// Not-compiled diagnostics for `source_type` and `destination_type`, when this build left either
/// out. Non-API source families (`files`, `postgres`, `sheets`, etc.) do not require the `http`
/// feature.
pub fn require_compiled_adapters_for_source(
    source_type: &str,
    destination_type: &str,
) -> Result<(), ValidationFailure> {
    use clyote_core::adapters::{not_compiled_diagnostic, source_not_compiled};
    let source_diag = if source_type == clyote_core::sources::SourceType::API.as_str() {
        source_not_compiled().map(|message| not_compiled_diagnostic("source", "", message))
    } else {
        None
    };
    let diagnostics = source_diag
        .into_iter()
        .chain(
            clyote_core::destinations::not_compiled(destination_type)
                .map(|message| not_compiled_diagnostic("destination", "/type", message)),
        )
        .collect::<Vec<_>>();
    if diagnostics.is_empty() {
        Ok(())
    } else {
        Err(ValidationFailure(diagnostics))
    }
}

/// The DuckDB database of the Pipeline is in the current folder, where releases before 0.3.2 looked.
/// The first command after an update may be one that only inspects, so each of them says it.
pub const DATABASE_ELSEWHERE: &str = "CLY-DUCKDB-PATH-ELSEWHERE";

/// The operator's validation refusal. A compiled-out type has its own diagnostic, which names
/// the Cargo feature. A database in another folder has one too, which names both places. Other validation failures direct the operator to the full validation report.
pub fn operator_configuration_code(failure: &ValidationFailure) -> &'static str {
    if failure
        .0
        .iter()
        .any(|diagnostic| diagnostic.code == "CLY-TYPE-NOT-COMPILED")
    {
        "CLY-TYPE-NOT-COMPILED"
    } else if failure
        .0
        .iter()
        .any(|diagnostic| diagnostic.code == "CLY-PIPELINE-DESTINATION-REQUIRED")
    {
        "CLY-PIPELINE-DESTINATION-REQUIRED"
    } else if failure
        .0
        .iter()
        .any(|diagnostic| diagnostic.code == DATABASE_ELSEWHERE)
    {
        DATABASE_ELSEWHERE
    } else {
        "CLY-CONFIGURATION-INVALID"
    }
}

/// The JSON form of the operator refusal, with the feature named when a type is compiled out.
pub fn operator_configuration_refusal(failure: &ValidationFailure) -> serde_json::Value {
    let code = operator_configuration_code(failure);
    let mut value = serde_json::json!({"code": code});
    if let Some(diagnostic) = failure.0.iter().find(|diagnostic| diagnostic.code == code) {
        value["message"] = serde_json::json!(diagnostic.message);
    } else if let Some(cause) = settings_cause(failure) {
        value["message"] = serde_json::json!(cause);
    }
    value
}

/// The diagnostics of `settings.yaml` in `failure`, one line each, as `clyote validate` gives
/// them. A refusal that keeps only a code says them: the person named no such file.
#[must_use]
pub fn settings_cause(failure: &ValidationFailure) -> Option<String> {
    let lines: Vec<String> = failure
        .0
        .iter()
        .filter(|diagnostic| diagnostic.document == "settings")
        .map(clyote_core::Diagnostic::line)
        .collect();
    (!lines.is_empty()).then(|| lines.join("\n"))
}
