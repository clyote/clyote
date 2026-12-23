//! `clyote reset state`: release the committed state of one stream.
use clyote_core::ValidatedConfiguration;
use clyote_core::commit::{CommitControlPort, CommitPointer};
use clyote_core::destinations::{ControlAccess, ControlHandle};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use serde_json::Value;
use std::{borrow::Cow, collections::BTreeSet, path::PathBuf, process::ExitCode};

use std::time::Duration;
use uuid::Uuid;

#[derive(clap::Args)]
pub(crate) struct ResetStateArgs {
    /// The Pipeline document whose destination holds the commit pointer.
    #[arg(long, hide = true)]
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
    use clyote_runtime::consent::{Answer, Expect, answer};
    let question = format!(
        "This releases the committed state of stream {stream}; its source data may be read and \
         written again. Type the stream name to reset it:"
    );
    match answer(&question, Expect::Word(stream)) {
        Answer::Agreed => Some(true),
        Answer::Declined => Some(false),
        Answer::NoTerminal => None,
    }
}

pub(crate) fn reset_state(args: ResetStateArgs) -> ExitCode {
    if args.plan {
        // The plan is refused where the reset would be: it reads the pointer and writes nothing.
        let planned = scope(&args).and_then(|()| {
            let (loaded, mut control) = open_state(&args, ControlAccess::ReadOnly)?;
            if let Some(place) = moved_from(&args, &loaded, &mut control, false)? {
                return Ok(format!(
                    "Would start this Pipeline over: its control records are recorded in {place}. \
                     Nothing was written."
                ));
            }
            let stream = stream_state(&args, &loaded, &mut control)?;
            Ok(format!(
                "Would reset the state of stream {}: its cursor and committed identity are \
                 released, and its source data may be read and written again. Nothing was \
                 written.",
                clyote_core::commit::stream_label(&stream)
            ))
        });
        return match planned {
            Ok(line) => {
                println!("{line}");
                ExitCode::from(EXIT_SUCCESS)
            }
            Err(error) => failed(&error),
        };
    }
    let confirmed = args.yes || typed_back(&args.stream) == Some(true);
    let result = reset_state_with(&args, confirmed, || {
        let (loaded, mut control) = open_state(&args, ControlAccess::ReadWrite)?;
        if let Some(place) = moved_from(&args, &loaded, &mut control, true)? {
            return Ok(Reset::StartedOver(place));
        }
        let stream = stream_state(&args, &loaded, &mut control)?;
        let reset_id = Uuid::new_v4().to_string();
        clyote_core::commit::reset_stream_state(
            &mut control,
            &loaded.pipeline_id,
            &stream,
            &reset_id,
            chrono::Utc::now(),
            Duration::from_secs(10),
        )
        .map(|receipt| Reset::Released(Box::new(receipt)))
        .map_err(|error| state_commit_error(&error))
    });
    match result {
        Ok(Reset::Released(receipt)) => {
            eprintln!(
                "Warning: source data may replay until a complete selected-stream commit advances state."
            );
            for line in reset_report(&receipt) {
                println!("{line}");
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Ok(Reset::StartedOver(place)) => {
            eprintln!(
                "Warning: `ops clean` removes the data that only the records in {place} name, once \
                 a run has committed. Do not point the Pipeline back at them: they are still there \
                 and would be read as current."
            );
            println!(
                "The next run of this Pipeline starts from the beginning. Its control records \
                 were in {place}."
            );
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(error) => failed(&error),
    }
}

/// What a reset did.
#[derive(Debug, PartialEq)]
enum Reset {
    /// The cursor of a stream was released.
    Released(Box<clyote_core::commit::StateResetReceipt>),
    /// The records of the Pipeline are in another place than its document now names, which the
    /// text names. The record beside the data now names the place the document does.
    StartedOver(String),
}

fn failed(error: &str) -> ExitCode {
    eprintln!("State reset failed: {error}");
    ExitCode::from(EXIT_NOT_STARTED)
}

/// The Pipeline of the reset and its control store.
fn open_state(
    args: &ResetStateArgs,
    access: ControlAccess,
) -> Result<(ValidatedConfiguration, ControlHandle), Cow<'static, str>> {
    use clyote_core::destinations::{ControlOpenError, ControlRequest};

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
        access,
    };
    let control = match clyote_core::destinations::open_control(request) {
        Ok(Some(control)) => control,
        Ok(None) => return Err(NO_POINTER.into()),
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
    Ok((loaded, control))
}

const NO_POINTER: &str = "pipeline_not_found: no commit pointer in the destination control store";

/// The key of the stream to reset, once it is known that there is something to reset: the
/// Pipeline selects the stream, or its commit pointer holds state for it. Nothing is written.
fn stream_state(
    args: &ResetStateArgs,
    loaded: &ValidatedConfiguration,
    control: &mut ControlHandle,
) -> Result<String, Cow<'static, str>> {
    let pointer = clyote_core::commit::read_pointer_snapshot(
        control,
        &loaded.pipeline_id,
        Duration::from_secs(10),
    )
    .map_err(|error| state_commit_error(&error))?
    .ok_or(NO_POINTER)?;
    Ok(resolve_stream(&args.stream, selected(loaded), &pointer)?)
}

fn selected(loaded: &ValidatedConfiguration) -> impl Iterator<Item = String> {
    loaded
        .plan
        .selected_stream_descriptors()
        .into_iter()
        .map(|stream| stream.stream_key)
}

/// The place the control records of the Pipeline were made in, when its document now points
/// somewhere with none. With `adopt` the records beside the data, those of its stages included,
/// then name the place the document does, so the next run starts from the beginning there.
fn moved_from(
    args: &ResetStateArgs,
    loaded: &ValidatedConfiguration,
    control: &mut ControlHandle,
    adopt: bool,
) -> Result<Option<String>, Cow<'static, str>> {
    let timeout = Duration::from_secs(10);
    let Some(place) = control
        .recorded_elsewhere(&loaded.pipeline_id, None, false, timeout)
        .map_err(|error| state_commit_error(&error))?
    else {
        return Ok(None);
    };
    // A mistyped stream drops nothing.
    let known: BTreeSet<String> = selected(loaded).collect();
    if !matches!(
        clyote_core::commit::find_stream_key(&args.stream, known.iter().map(String::as_str)),
        Ok(Some(_))
    ) {
        return Err(format!(
            "{STREAM_UNKNOWN}: the pipeline does not select stream `{}`, so nothing was reset.",
            args.stream
        )
        .into());
    }
    if adopt {
        // The stages first: a reset that stops half way is run again.
        for (id, prefix) in stage_records(args, loaded) {
            control
                .recorded_elsewhere(&id, prefix.as_deref(), true, timeout)
                .map_err(|error| state_commit_error(&error))?;
        }
        control
            .recorded_elsewhere(&loaded.pipeline_id, None, true, timeout)
            .map_err(|error| state_commit_error(&error))?;
    }
    Ok(Some(place))
}

/// Every pipeline ID a stage of the Pipeline keeps records under, with each destination prefix
/// its records may lie under: that of the Pipeline's own store (`None`), the destination's, the
/// bucket root and the one the stage writes under. A stage with a destination of its own in
/// another bucket is not reached.
fn stage_records(
    args: &ResetStateArgs,
    loaded: &ValidatedConfiguration,
) -> Vec<(String, Option<String>)> {
    use clyote_core::transform::{Tool, stages};
    let Some(document) = args
        .pipeline
        .as_deref()
        .and_then(|path| clyote_core::read_document_value(path, "pipeline").ok())
    else {
        return Vec::new();
    };
    let configured = clyote_core::destinations::destination_document(&loaded.destination_bytes)
        .and_then(|destination| destination.get("prefix")?.as_str().map(str::to_owned))
        .unwrap_or_default();
    let mut records = Vec::new();
    for stage in Tool::ALL
        .into_iter()
        .flat_map(|tool| stages(&document, tool))
    {
        let mut prefixes = vec![None, Some(configured.clone()), Some(String::new())];
        if let Some(prefix) = stage
            .value
            .pointer("/output/prefix")
            .and_then(Value::as_str)
        {
            prefixes.push(Some(prefix.to_owned()));
        }
        let outputs = stage.value["outputs"].as_object().into_iter().flatten();
        let ids = std::iter::once(stage.id.to_owned())
            .chain(outputs.map(|(table, _)| format!("{}--{table}", stage.id)));
        for id in ids {
            records.extend(prefixes.iter().map(|prefix| (id.clone(), prefix.clone())));
        }
    }
    records
}

/// The code of the refusal of a stream there is nothing to reset for.
const STREAM_UNKNOWN: &str = "CLY-STATE-RESET-STREAM-UNKNOWN";

/// The key of the stream `label` names, or the refusal that lists the streams there are. A stream
/// the Pipeline no longer selects stays known for as long as the pointer holds state for it.
fn resolve_stream(
    label: &str,
    selected: impl IntoIterator<Item = String>,
    pointer: &CommitPointer,
) -> Result<String, String> {
    let mut known: BTreeSet<String> = selected.into_iter().collect();
    known.extend(pointer.streams.keys().cloned());
    known.extend(pointer.external_streams.keys().cloned());
    known.extend(pointer.cursor_states.keys().cloned());
    known.extend(pointer.continuations.keys().cloned());
    match clyote_core::commit::find_stream_key(label, known.iter().map(String::as_str)) {
        Ok(Some(key)) => Ok(key),
        Ok(None) => {
            let listed = known
                .iter()
                .map(|key| clyote_core::commit::stream_label(key))
                .collect::<Vec<_>>()
                .join(", ");
            Err(format!(
                "{STREAM_UNKNOWN}: the pipeline does not select stream `{label}` and holds \
                 no state for it, so nothing was reset. Known streams: {listed}."
            ))
        }
        Err(several) => Err(format!(
            "{STREAM_UNKNOWN}: more than one stream is named `{label}`, so nothing was reset. \
             Name one of: {}.",
            several.join(", ")
        )),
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

/// A reset names one Pipeline document and one stream.
fn scope(args: &ResetStateArgs) -> Result<(), Cow<'static, str>> {
    let named = args
        .pipeline
        .as_ref()
        .is_some_and(|path| !path.as_os_str().is_empty());
    if !named || args.stream.is_empty() {
        return Err("CLY-STATE-RESET-SCOPE-INVALID".into());
    }
    Ok(())
}

fn reset_state_with(
    args: &ResetStateArgs,
    confirmed: bool,
    reset: impl FnOnce() -> Result<Reset, Cow<'static, str>>,
) -> Result<Reset, Cow<'static, str>> {
    scope(args)?;
    if !confirmed {
        return Err("CLY-STATE-RESET-CONFIRMATION-REQUIRED".into());
    }
    reset()
}

#[cfg(test)]
#[path = "../../tests/unit/commands/state/tests.rs"]
mod tests;
