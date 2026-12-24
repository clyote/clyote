//! `clyote list streams`: emit available streams and resolved manifest schemas.
use clyote_core::execution::ExecutionError;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS, Exit};
use clyote_runtime::table;
use std::{path::PathBuf, process::ExitCode};

use super::limits;
use super::source_failure::SourceOperationError;

#[derive(clap::Args)]
pub(crate) struct DiscoverArgs {
    /// Pipeline document; it names its source and destination.
    #[arg(long, hide = true)]
    pub(crate) pipeline: Option<PathBuf>,
    /// Print the streams as JSON.
    #[arg(long)]
    pub(crate) json: bool,
}

pub(crate) fn discover(args: DiscoverArgs) -> ExitCode {
    match discover_catalog(&args) {
        Ok(catalog) => {
            if !args.json && table::at_terminal() {
                for line in stream_lines(&catalog) {
                    clyote_runtime::result::print_line(&line);
                }
            } else {
                clyote_runtime::result::print_line(
                    &serde_json::to_string(&catalog).expect("catalog serializes"),
                );
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(message) => fail(&args, message).0,
    }
}

/// The streams of a catalog as a person reads them; `--json` has each stream's schema.
fn stream_lines(catalog: &serde_json::Value) -> Vec<String> {
    let joined = |value: &serde_json::Value| -> String {
        match value {
            serde_json::Value::Array(parts) => parts
                .iter()
                .map(|part| match part {
                    serde_json::Value::Array(path) => {
                        path.iter().map(table::cell).collect::<Vec<_>>().join(".")
                    }
                    other => table::cell(other),
                })
                .collect::<Vec<_>>()
                .join(", "),
            other => table::cell(other),
        }
    };
    let or_dash = |text: String| {
        if text.is_empty() {
            "-".to_owned()
        } else {
            text
        }
    };
    let rows = catalog["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|stream| {
            let name = table::cell(&stream["name"]);
            let name = match stream["namespace"].as_str() {
                Some(namespace) => format!("{namespace}/{name}"),
                None => name,
            };
            vec![
                name,
                or_dash(joined(&stream["supported_sync_modes"])),
                or_dash(joined(&stream["primary_key"])),
                or_dash(joined(&stream["cursor_field"])),
                stream["json_schema"]["properties"]
                    .as_object()
                    .map_or_else(|| "-".to_owned(), |fields| fields.len().to_string()),
            ]
        })
        .collect();
    table::listing(
        &["STREAM", "SYNC MODES", "PRIMARY KEY", "CURSOR", "FIELDS"],
        rows,
        true,
    )
}

pub(crate) fn discover_catalog(
    args: &DiscoverArgs,
) -> Result<serde_json::Value, SourceOperationError> {
    use clyote_core::execution::SystemClock;
    let limits = limits::probe_limits(&clyote_core::read_pipeline_limits(args.pipeline.as_deref()));
    let mut http = super::source_client(clyote_core::read_pipeline_transport(
        args.pipeline.as_deref(),
    ))?;
    let mut secrets = super::composition::secrets().map_err(SourceOperationError::from)?;
    let mut clock = SystemClock::default();
    let loaded = super::load_executable_source_pipeline_with_ports(
        args.pipeline.as_deref(),
        clyote_core::LoadScope::All,
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map_err(SourceOperationError::from)?;
    super::insecure_transport::warn_on_stderr(loaded.plan.insecure_http_hosts());
    let remaining_limits = loaded.remaining_execution_limits(&limits);
    discover_plan(
        &loaded.plan,
        &loaded.resolver_secret_pins,
        &remaining_limits,
        &mut http,
        &mut secrets,
        &mut clock,
    )
    .map_err(|error| {
        // A secret read from the environment is refused by its name, not only by its code.
        if matches!(&error, SourceOperationError::Runtime(runtime)
            if matches!(runtime.primary_error(), ExecutionError::Secret))
            && let Some(failure) =
                super::composition::unset_env_secret(&loaded.plan, "CLY-EXECUTION-SECRET")
        {
            return SourceOperationError::Validation(failure);
        }
        error
    })
}

fn discover_plan(
    plan: &clyote_core::execution::ExecutionPlan,
    pins: &std::collections::BTreeMap<String, String>,
    limits: &clyote_core::execution::Limits,
    http: &mut impl clyote_core::execution::HttpPort,
    secrets: &mut impl clyote_core::execution::SecretPort,
    clock: &mut impl clyote_core::execution::Clock,
) -> Result<serde_json::Value, SourceOperationError> {
    use clyote_core::execution::DiscardSink;
    let mut streams = plan.discover_streams();
    let selected_streams = plan.selected_stream_descriptors();
    let mut discard = DiscardSink;
    let context = clyote_core::sources::SourceRunContext {
        config: plan.source_config(),
        secret_references: plan.secret_references(),
        selected_streams,
        adapter_plan: plan.source_adapter_plan(),
        committed_cursor_states: Default::default(),
        limits,
        mode: clyote_core::execution::Mode::Discover,
        allow_incremental: false,
        pins,
        http,
        secrets,
        clock,
        sink: clyote_core::protect::SourceSink::new(&mut discard, plan.protection()),
        lease_supervisor: None,
        cancellation: None,
    };
    let outcome = clyote_core::sources::execute_selected(plan, plan.source_type(), context)
        .map_err(SourceOperationError::from)?;
    if !outcome.discovered_streams.is_empty() {
        return Ok(serde_json::json!({"streams": outcome.discovered_streams}));
    }
    for (index, stream) in streams.iter_mut().enumerate() {
        if let Some(schema) = outcome.discovered_schemas.get(&index) {
            stream.json_schema = Some(schema.clone());
            stream.schema_is_dynamic = false;
        }
    }
    Ok(serde_json::json!({"streams": streams}))
}

fn fail(args: &DiscoverArgs, message: SourceOperationError) -> Exit {
    if args.json {
        eprintln!("{}", message.json("error"));
    } else {
        eprint!("{}", message.stderr_text());
    }
    Exit::code(EXIT_NOT_STARTED)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/discover/tests.rs"]
mod tests;
