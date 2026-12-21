//! The `clyote transform` pipelines of a serve project. A listed entry with a `stage` of a Pipeline document's `transform` key
//! runs as a `clyote transform run --stage` child of the serve process: the extract-and-load runtime
//! holds none of `clyote transform`. The child is what the companion lookup finds (`CLYOTE_TRANSFORM_BIN`,
//! else this executable when it holds the transform surface, else `clyote transform` beside it; `PATH`
//! is not searched), started with the document, the run's idempotency key and
//! `--json`, so `clyote transform` takes the run's lease itself and its exit code is the run's: `0` succeeded, idle or reused, `3`
//! failed, `4` cancelled, `2` refused.
//!
//! - **Admission and memory.** A `clyote transform` run is admitted like any run: it holds one of the
//!   process's `max_concurrent_runs` slots and one of its class's. Its memory is one run's share of
//!   the process (`memory_bytes / max_concurrent_runs`, else the instance memory split the same
//!   way): the share is its `--memory-limit-bytes` and its `CLYOTE_INSTANCE_MEMORY_BYTES`, from which
//!   `clyote transform` sizes its stage buffers (a quarter each).
//! - **Logs.** The child's structured events reach this process's log through the path of a
//!   `clyote run` child, with the same event names and fields kept; its free text is dropped.
//! - **Budget groups.** A `clyote transform` run sends no source request, so no budget group applies to it.
//! - **Stop.** SIGTERM reaches every child through the process's child registry; the child records
//!   its run cancelled and exits `4`.
//! - **Validation.** `clyote transform validate` is the offline check, run as a child by `clyote validate
//!   --serve-project` (skipped with a warning when clyote transform is not installed) and by the start of
//!   `clyote serve` (which refuses to start without `clyote transform`).
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use clyote_runtime::companion::Located;
use serde_json::{Value, json};

use super::project::{self, ServeProject};
use super::readiness::ReadinessProbes;
use super::{Children, log};
use crate::commands::companion::{self, TRANSFORM, ToolValidation};
use crate::commands::resources::{ResourceArgs, child_environment};

/// The environment variable that names the instance memory a run sizes its buffers from.
const INSTANCE_MEMORY_ENV: &str = clyote_core::product::env::INSTANCE_MEMORY_BYTES;
/// The environment variable of a configuration pin.
const PIPELINE_PIN_ENV: &str = clyote_core::product::env::PIPELINE_CONFIG_SHA256;
/// The code of a serve project whose `clyote transform` pipeline needs a `clyote transform` executable none was found.
const CLYOTE_TRANSFORM_MISSING: &str = "CLY-SERVE-TRANSFORM-MISSING";
const CLYOTE_TRANSFORM_MISSING_MESSAGE: &str = "A serve project that lists an entry with a transform stage needs `clyote transform`: a clyote built with `transform`, or CLYOTE_TRANSFORM_BIN naming an executable that runs it.";

/// The diagnostic object of a serve project entry, as `clyote validate --json` prints it.
fn diagnostic(code: &str, index: usize, message: &str) -> Value {
    clyote_core::diagnostic_registry::with_hint(json!({
        "code": code,
        "document": "serve",
        "path": format!("/pipelines/{index}"),
        "message": message,
    }))
}

/// What `clyote transform validate` found for the `clyote transform` pipelines of a project.
#[derive(Debug, Default)]
pub(crate) struct TransformChecks {
    /// The refusals, as diagnostic objects: `CLY-SERVE-TRANSFORM-INVALID` for each refused entry,
    /// then `clyote transform`'s own diagnostics with the entry's place in their path.
    pub(crate) failures: Vec<Value>,
    /// Set when nothing was checked: `clyote transform` is not installed. The diagnostic object of the warning.
    pub(crate) skipped: Option<Value>,
}

/// Check every `clyote transform` pipeline of `project` with `clyote transform validate`, offline.
pub(crate) fn check_transforms(project: &ServeProject) -> TransformChecks {
    checked_program(project).1
}

fn checked_program(project: &ServeProject) -> (Option<Located>, TransformChecks) {
    let mut checks = TransformChecks::default();
    let Some(first) = project
        .entries
        .iter()
        .position(|entry| entry.is_transform())
    else {
        return (None, checks);
    };
    let program = match companion::installed(&TRANSFORM) {
        Ok(located) => located,
        Err(why) => {
            let mut warning = diagnostic(
                CLYOTE_TRANSFORM_MISSING,
                first,
                CLYOTE_TRANSFORM_MISSING_MESSAGE,
            );
            warning["detail"] = json!(why);
            checks.skipped = Some(warning);
            return (None, checks);
        }
    };
    if let Err(message) = companion::verify(&TRANSFORM, &program) {
        checks
            .failures
            .push(diagnostic(companion::INCOMPATIBLE, first, &message));
        return (None, checks);
    }
    for (index, entry) in project.entries.iter().enumerate() {
        if !entry.is_transform() {
            continue;
        }
        let mut args = vec![
            OsString::from("--pipeline"),
            entry.pipeline.clone().into_os_string(),
            OsString::from("--json"),
        ];
        if let Some(stage) = entry.stage() {
            args.push(OsString::from("--stage"));
            args.push(OsString::from(stage));
        }
        match companion::validate_program(&program, &args) {
            ToolValidation::Passed => {}
            ToolValidation::Skipped(why) => {
                let mut warning = diagnostic(
                    CLYOTE_TRANSFORM_MISSING,
                    index,
                    CLYOTE_TRANSFORM_MISSING_MESSAGE,
                );
                warning["detail"] = json!(why);
                checks.skipped = Some(warning);
                return (None, checks);
            }
            ToolValidation::Failed(output) => {
                checks.failures.extend(refusal(index, &output));
            }
        }
    }
    (Some(program), checks)
}

/// The diagnostics of an entry `clyote transform validate` refused, from its output: `clyote transform`'s own
/// diagnostics, each with the entry's place in its path, or its output as a detail when it printed
/// no diagnostic list.
fn refusal(index: usize, output: &str) -> Vec<Value> {
    let mut found = diagnostic(
        project::TRANSFORM_INVALID,
        index,
        project::TRANSFORM_INVALID_MESSAGE,
    );
    match serde_json::from_str::<Value>(output) {
        Ok(Value::Array(diagnostics)) => {
            let mut all = vec![found];
            all.extend(diagnostics.into_iter().map(|mut diagnostic| {
                let path = diagnostic["path"].as_str().unwrap_or_default().to_owned();
                diagnostic["path"] = json!(format!("/pipelines/{index}{path}"));
                clyote_core::diagnostic_registry::with_hint(diagnostic)
            }));
            all
        }
        _ => {
            found["detail"] = json!(output);
            vec![found]
        }
    }
}

/// The start-up check of `clyote serve`: the `clyote transform` executable, when a `clyote transform` pipeline is
/// listed, and `clyote transform validate` of each. The refusal is the diagnostics to print.
pub(super) fn startup_check(project: &ServeProject) -> Result<Option<Located>, Vec<Value>> {
    let (program, checks) = checked_program(project);
    if let Some(warning) = checks.skipped {
        return Err(vec![warning]);
    }
    if !checks.failures.is_empty() {
        return Err(checks.failures);
    }
    Ok(program)
}

/// The environment that gives a `clyote transform` child one run's share of the process memory: the share of
/// the project's `memory_bytes` when it names one, else the instance memory split among the runs.
pub(super) fn memory_environment(memory_bytes: Option<usize>, runs: u32) -> Vec<(String, String)> {
    match memory_bytes {
        Some(total) => vec![(
            INSTANCE_MEMORY_ENV.to_owned(),
            (total / runs.max(1) as usize).to_string(),
        )],
        None => child_environment(runs),
    }
}

/// Runs a `clyote transform` pipeline once as a `clyote transform run` child.
pub(super) struct TransformRunner {
    pub(super) program: Located,
    /// The runs the process holds at once, among which the memory is split.
    pub(super) runs: u32,
    /// The resource options of every run, the project's `memory_bytes` in them.
    pub(super) resources: ResourceArgs,
    /// [`memory_environment`] of the project.
    pub(super) memory: Vec<(String, String)>,
    pub(super) children: Arc<Children>,
}

impl TransformRunner {
    /// The `clyote transform run` of one run of the pipeline at `pipeline`.
    #[cfg(test)]
    pub(super) fn command(
        &self,
        pipeline: &Path,
        pin: Option<&str>,
        idempotency_key: &str,
    ) -> Command {
        self.stage_command(pipeline, None, pin, idempotency_key)
    }

    /// The `clyote transform run` of one run of the stage `stage` of the Pipeline at `pipeline`.
    pub(super) fn stage_command(
        &self,
        pipeline: &Path,
        stage: Option<&str>,
        pin: Option<&str>,
        idempotency_key: &str,
    ) -> Command {
        let mut command = self.program.command();
        command.arg("run").arg("--pipeline").arg(pipeline);
        if let Some(stage) = stage {
            command.arg("--stage").arg(stage);
        }
        command
            .arg(super::idempotency_key_argument(idempotency_key))
            .arg("--json")
            .args(self.resources.child_args(self.runs))
            .envs(self.memory.iter().cloned())
            .env(
                clyote_core::product::env::TRANSFORM_LOG_LEVEL,
                log::level().as_str(),
            )
            .stdin(Stdio::null());
        clyote_core::serve_auth::remove_serve_variables(&mut command);
        match pin {
            Some(pin) => command.env(PIPELINE_PIN_ENV, pin),
            None => command.env_remove(PIPELINE_PIN_ENV),
        };
        #[cfg(feature = "otel")]
        crate::commands::telemetry::trace_context::configure_child(&mut command);
        command
    }

    /// Run the pipeline once and answer as `POST /run` does for a `clyote run` child.
    pub(super) fn run(
        &self,
        pipeline_id: &str,
        pipeline: &Path,
        stage: Option<&str>,
        pin: Option<&str>,
        idempotency_key: &str,
    ) -> (u16, Vec<u8>) {
        let mut command = self.stage_command(pipeline, stage, pin, idempotency_key);
        let started = std::time::Instant::now();
        match super::service_child_output(&mut command, &self.children, |event| {
            log::emit_relayed(&event);
        }) {
            Ok(output) => {
                log::emit(&exited_event(
                    pipeline_id,
                    output.status.code(),
                    started.elapsed(),
                ));
                super::project_service_output(
                    output.status.success(),
                    &output.stdout,
                    &output.stderr,
                )
            }
            Err(_) => (500, br#"{"code":"runtime_unavailable"}"#.to_vec()),
        }
    }
}

/// The event of a `clyote transform` child that ended: its exit code (`null` when a signal ended it) and how
/// long it ran.
fn exited_event(pipeline_id: &str, code: Option<i32>, elapsed: Duration) -> Value {
    json!({
        "severity": "INFO",
        "message": "clyote_serve_transform_exited",
        "pipeline_id": pipeline_id,
        "exit_code": code,
        "elapsed_ms": u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
    })
}

/// The readiness of a `clyote transform` stage: its document still holds it, and `clyote transform` is found. Its secrets and its control store are `clyote transform`'s to
/// reach when it runs, so those two checks pass.
pub(super) struct TransformProbes {
    pub(super) pipeline: PathBuf,
    pub(super) pipeline_id: String,
    /// The stage the entry runs; its document must still hold it.
    pub(super) stage: String,
}

impl ReadinessProbes for TransformProbes {
    fn configuration(&self) -> bool {
        project::transform_stage_id(&self.pipeline, &self.stage).as_deref()
            == Some(self.pipeline_id.as_str())
            && companion::installed(&TRANSFORM).is_ok()
    }

    fn secrets(&self, _: Duration) -> bool {
        true
    }

    fn control_store(&self, _: Duration) -> bool {
        true
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/serve/transform_tests.rs"]
mod tests;
