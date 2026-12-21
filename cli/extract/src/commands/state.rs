//! `clyote reset state`: release the committed state of one stream.
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::{borrow::Cow, path::PathBuf, process::ExitCode};

use std::time::Duration;
use uuid::Uuid;

#[derive(clap::Args)]
pub(crate) struct ResetStateArgs {
    /// The Pipeline document whose destination holds the commit pointer.
    #[arg(long)]
    pub(crate) pipeline: Option<PathBuf>,
    /// The stream to reset: its name, or `namespace/name` for a stream with a namespace.
    #[arg(long)]
    stream: String,
    /// Say what would be reset, and write nothing.
    #[arg(long, conflicts_with = "yes")]
    plan: bool,
    /// Reset without asking. Needed without a terminal.
    #[arg(long)]
    yes: bool,
}

/// Whether the person at the terminal typed the name of the stream back; `None` without a terminal.
fn typed_back(stream: &str) -> Option<bool> {
    use std::io::{BufRead, IsTerminal, Write};
    if !std::io::stdin().is_terminal() || !std::io::stderr().is_terminal() {
        return None;
    }
    eprint!(
        "This releases the committed state of stream {stream}; its source data may be read and \
         written again. Type the stream name to reset it: "
    );
    let _ = std::io::stderr().flush();
    let mut answer = String::new();
    std::io::stdin().lock().read_line(&mut answer).ok()?;
    Some(answer.trim() == stream)
}

pub(crate) fn reset_state(args: ResetStateArgs) -> ExitCode {
    if args.plan {
        println!(
            "Would reset the state of stream {}: its cursor and committed identity are released, \
             and its source data may be read and written again. Nothing was written.",
            args.stream
        );
        return ExitCode::from(EXIT_SUCCESS);
    }
    let confirmed = args.yes || typed_back(&args.stream) == Some(true);
    let result = reset_state_with(&args, confirmed, || {
        use clyote_core::commit::CommitControlPort;
        use clyote_core::destinations::{ControlAccess, ControlOpenError, ControlRequest};

        let loaded = super::load_pipeline(args.pipeline.as_deref()).map_err(|failure| {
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
            &clyote_core::commit::stream_key_of_label(&args.stream),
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
    confirmed: bool,
    reset: impl FnOnce() -> Result<clyote_core::commit::StateResetReceipt, Cow<'static, str>>,
) -> Result<clyote_core::commit::StateResetReceipt, Cow<'static, str>> {
    let named = args
        .pipeline
        .as_ref()
        .is_some_and(|path| !path.as_os_str().is_empty());
    if !named || args.stream.is_empty() {
        return Err("CLY-STATE-RESET-SCOPE-INVALID".into());
    }
    if !confirmed {
        return Err("CLY-STATE-RESET-CONFIRMATION-REQUIRED".into());
    }
    reset()
}

#[cfg(test)]
#[path = "../../tests/unit/commands/state/tests.rs"]
mod tests;
