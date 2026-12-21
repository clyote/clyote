//! `clyote state`: show the committed state of a pipeline or reset the state of one stream.
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::{borrow::Cow, path::PathBuf, process::ExitCode};

use clap::Subcommand;
use std::time::Duration;
use uuid::Uuid;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct StateArgs {
    #[command(subcommand)]
    pub(crate) command: StateCommand,
}

#[derive(Subcommand)]
pub(crate) enum StateCommand {
    /// Show the committed state of every stream of a pipeline: cursor, output schema, last committed run.
    Show(super::state_show::ShowStateArgs),
    /// Clear the state of exactly one stream and release its committed identity.
    Reset(ResetStateArgs),
}

#[derive(clap::Args)]
pub(crate) struct ResetStateArgs {
    /// The Pipeline document whose destination holds the commit pointer.
    #[arg(long)]
    pipeline: PathBuf,
    /// The stream to reset: its name, or `namespace/name` for a stream with a namespace.
    #[arg(long)]
    stream_key: String,
    /// Must exactly match --stream-key to confirm this reset.
    #[arg(long)]
    confirm: Option<String>,
}

pub(crate) fn reset_state(args: ResetStateArgs) -> ExitCode {
    let result = reset_state_with(&args, || {
        use clyote_core::commit::CommitControlPort;
        use clyote_core::destinations::{ControlAccess, ControlOpenError, ControlRequest};

        let loaded = super::load_pipeline(Some(args.pipeline.as_path())).map_err(|failure| {
            let code = clyote_runtime::load::operator_configuration_code(&failure);
            if let Some(diagnostic) = failure.0.iter().find(|diagnostic| diagnostic.code == code) {
                return Cow::Owned(format!("{code}: {}", diagnostic.message));
            }
            Cow::Borrowed(code)
        })?;
        let mut secrets = clyote_runtime::composition::LazySecrets::default();
        let request = ControlRequest {
            loaded: &loaded,
            secrets: &mut secrets,
            configured_bucket: std::env::var(clyote_core::product::env::CONTROL_BUCKET).ok(),
            access: ControlAccess::ReadWrite,
        };
        let mut control = match clyote_core::destinations::open_control(request) {
            Ok(Some(control)) => control,
            Ok(None) => {
                return Err(
                    "pipeline_not_found: no commit pointer in the destination control store".into(),
                );
            }
            Err(ControlOpenError::Unsupported) => {
                return Err(format!(
                    "{} for destination type {}",
                    clyote_core::destinations::OPERATION_UNSUPPORTED,
                    loaded.destination_type
                )
                .into());
            }
            Err(ControlOpenError::Invalid(code)) => return Err(code.into()),
            Err(ControlOpenError::Unavailable) => return Err("storage_failed".into()),
        };
        let pointer = clyote_core::commit::pointer_path(&loaded.pipeline_id);
        match control.read(&pointer, Duration::from_secs(10)) {
            Ok(Some(_)) => {}
            Ok(None) => {
                return Err(
                    "pipeline_not_found: no commit pointer in the destination control store".into(),
                );
            }
            Err(_) => return Err("storage_failed".into()),
        }
        let reset_id = Uuid::new_v4().to_string();
        clyote_core::commit::reset_stream_state(
            &mut control,
            &loaded.pipeline_id,
            &clyote_core::commit::stream_key_of_label(&args.stream_key),
            &reset_id,
            chrono::Utc::now(),
            Duration::from_secs(10),
        )
        .map_err(|error| state_commit_error(&error))
    });
    match result {
        Ok(receipt) => {
            eprintln!(
                "Warning: source data may replay until a complete selected-stream commit advances state."
            );
            for line in reset_report(&receipt) {
                println!("{line}");
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(error) => {
            eprintln!("State reset failed: {error}");
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

/// The lines a reset prints for audit: the receipt, then what the reset cleared for the stream.
fn reset_report(receipt: &clyote_core::commit::StateResetReceipt) -> Vec<String> {
    let yes_no = |value: bool| if value { "yes" } else { "no" };
    let mut lines = vec![format!(
        "Cursor reset committed at pointer generation {} (audit ID: {}).",
        receipt.pointer_generation, receipt.audit.reset_id
    )];
    match &receipt.cleared {
        Some(cleared) => {
            lines.push(format!(
                "Cleared cursor checkpoint: {}.",
                yes_no(cleared.cursor)
            ));
            lines.push(format!(
                "Cleared external table reference: {}.",
                yes_no(cleared.external_table)
            ));
            lines.push(match &cleared.identity {
                Some(identity) => format!(
                    "Released stream identity: schema {}, format {}. The next commit adopts a successor identity only when its columns are unchanged.",
                    identity.schema, identity.format
                ),
                None => "Released stream identity: none (the stream has no committed view).".to_owned(),
            });
        }
        None => lines.push(
            "Reset was already applied under this audit ID; no clearing to report.".to_owned(),
        ),
    }
    lines
}

/// The safe state operation failure: the stable commit-error code, or, for a pipeline
/// whose run state belongs to a destination this build left out, the message
/// naming the missing feature.
fn state_commit_error(error: &clyote_core::commit::CommitError) -> Cow<'static, str> {
    match error {
        clyote_core::commit::CommitError::AdapterNotCompiled(message) => {
            format!("CLY-TYPE-NOT-COMPILED: {message}").into()
        }
        _ => clyote_runtime::exit::operator_commit_error(error).into(),
    }
}

fn reset_state_with(
    args: &ResetStateArgs,
    reset: impl FnOnce() -> Result<clyote_core::commit::StateResetReceipt, Cow<'static, str>>,
) -> Result<clyote_core::commit::StateResetReceipt, Cow<'static, str>> {
    if args.pipeline.as_os_str().is_empty() || args.stream_key.is_empty() {
        return Err("CLY-STATE-RESET-SCOPE-INVALID".into());
    }
    if args.confirm.as_deref() != Some(args.stream_key.as_str()) {
        return Err("CLY-STATE-RESET-CONFIRMATION-REQUIRED".into());
    }
    reset()
}

#[cfg(test)]
#[path = "../../tests/unit/commands/state/tests.rs"]
mod tests;
