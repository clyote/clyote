//! `clyote reset state`: release the committed state of one stream.
use clyote_core::ValidatedConfiguration;
use clyote_core::commit::{CommitControlPort, CommitPointer};
use clyote_core::destinations::{ControlAccess, ControlHandle};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS, EXIT_USAGE};
use clyote_runtime::outln;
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
    #[arg(long = "stream", id = "stream", value_name = "STREAM", hide = true)]
    pub(crate) given: Option<String>,
    /// The stream named, by `--stream` or as PIPELINE.STREAM.
    #[arg(skip)]
    pub(crate) stream: String,
    /// Say what would be reset, and write nothing.
    #[arg(long, conflicts_with = "yes")]
    plan: bool,
    /// Reset without asking. Needed without a terminal.
    #[arg(long)]
    yes: bool,
    /// Start the whole Pipeline over where its document points now, when its control records are
    /// in another place (`CLY-CONTROL-MOVED`).
    #[arg(long)]
    start_over: bool,
}

/// Whether the person at the terminal typed the name of the stream back; `None` without a terminal.
fn typed_back(stream: &str, start_over: bool) -> Option<bool> {
    use clyote_runtime::consent::{Answer, Expect, answer};
    let question = if start_over {
        format!(
            "This starts the whole Pipeline over, not one stream: every stream and stage reads \
             from the beginning where the document now points, and the records in the former \
             place are left behind. Type the stream name {stream} to start over:"
        )
    } else {
        format!(
            "This releases the committed state of stream {stream}; its source data may be read \
             and written again. Type the stream name to reset it:"
        )
    };
    match answer(&question, Expect::Word(stream)) {
        Answer::Agreed => Some(true),
        Answer::Declined => Some(false),
        Answer::NoTerminal => None,
    }
}

/// What a reset says of the data that may be read again.
const REPLAY_WARNING: &str =
    "source data may replay until a complete selected-stream commit advances state.";

/// The reset, or with `--plan` what it would be. With `json`, one object on stdout, and a failure
/// is one object on stderr.
pub(crate) fn reset_state(args: ResetStateArgs, json: bool) -> ExitCode {
    if args.plan {
        // The plan is refused where the reset would be: it reads the pointer and writes nothing.
        let planned = scope(&args).and_then(|()| {
            let (loaded, mut control) = open_state(&args, ControlAccess::ReadOnly)?;
            if let Some(moved) = consented_move(&args, &loaded, &mut control, false)? {
                return Ok((loaded.pipeline_id, moved.stream, Some(moved.place)));
            }
            let stream = stream_state(&args, &loaded, &mut control)?;
            Ok((loaded.pipeline_id, stream, None))
        });
        return match planned {
            Ok((pipeline_id, stream, place)) if json => {
                let mut said = serde_json::json!({
                    "pipeline_id": pipeline_id,
                    "stream": clyote_core::commit::stream_label(&stream),
                    "plan": true,
                    "reset": false,
                    "starts_over": place.is_some(),
                });
                if let Some(place) = place {
                    said["recorded_place"] = Value::String(place);
                }
                outln!("{said}");
                ExitCode::from(EXIT_SUCCESS)
            }
            Ok((_, _, Some(place))) => {
                outln!(
                    "Would start this Pipeline over: its control records are recorded in {place}. \
                     Nothing was written."
                );
                ExitCode::from(EXIT_SUCCESS)
            }
            Ok((_, stream, None)) => {
                outln!(
                    "Would reset the state of stream {}: its cursor and committed identity are \
                     released, and its source data may be read and written again. Nothing was \
                     written.",
                    clyote_core::commit::stream_label(&stream)
                );
                ExitCode::from(EXIT_SUCCESS)
            }
            Err(error) => failed(&error, json),
        };
    }
    let answer = if args.yes {
        Some(true)
    } else {
        typed_back(&args.stream, args.start_over)
    };
    let Some(confirmed) = answer else {
        return unasked(json);
    };
    let result = reset_state_with(&args, confirmed, || {
        let (loaded, mut control) = open_state(&args, ControlAccess::ReadWrite)?;
        if let Some(moved) = consented_move(&args, &loaded, &mut control, true)? {
            return Ok(Reset::StartedOver {
                pipeline_id: loaded.pipeline_id,
                stream: moved.stream,
                place: moved.place,
                lost: moved.lost,
            });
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
        Ok(Reset::Released(receipt)) if json => {
            outln!("{}", reset_json(&receipt));
            ExitCode::from(EXIT_SUCCESS)
        }
        Ok(Reset::Released(receipt)) => {
            eprintln!("Warning: {REPLAY_WARNING}");
            for line in reset_report(&receipt) {
                outln!("{line}");
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Ok(Reset::StartedOver {
            pipeline_id,
            stream,
            place,
            lost,
        }) if json => {
            let warning = if lost {
                lost_warning(&place)
            } else {
                left_behind_warning(&place)
            };
            outln!(
                "{}",
                started_over_json(&pipeline_id, &stream, &place, &warning)
            );
            ExitCode::from(EXIT_SUCCESS)
        }
        Ok(Reset::StartedOver {
            place, lost: false, ..
        }) => {
            eprintln!("Warning: {}", left_behind_warning(&place));
            outln!(
                "The next run of this Pipeline starts from the beginning. Its control records \
                 were in {place}."
            );
            ExitCode::from(EXIT_SUCCESS)
        }
        Ok(Reset::StartedOver { place, .. }) => {
            eprintln!("Warning: {}", lost_warning(&place));
            outln!(
                "What had lost its control records in {place} starts from the beginning on the \
                 next run."
            );
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(error) => failed(&error, json),
    }
}

/// What a reset did.
#[derive(Debug, PartialEq)]
enum Reset {
    /// The cursor of a stream was released.
    Released(Box<clyote_core::commit::StateResetReceipt>),
    /// The records of the Pipeline are in another place than its document now names, or are not
    /// there any more. The record beside the data now names the place the document does, and says
    /// nothing was committed there.
    StartedOver {
        pipeline_id: String,
        /// The key of the stream that was named.
        stream: String,
        /// The place the records were left in, or lost from.
        place: String,
        lost: bool,
    },
}

/// What a start over says of the records it leaves where they are.
fn left_behind_warning(place: &str) -> String {
    format!(
        "`ops clean` removes the data that only the records in {place} name, once a run has \
         committed. They are still there and are stale: a run or `ops clean` pointed back at them \
         is refused."
    )
}

/// What a start over says when the records are lost.
fn lost_warning(place: &str) -> String {
    format!(
        "`ops clean` removes the data that only the lost records named, once a run has committed; \
         until then a reader of the files may see rows twice. Do not restore the former records in \
         {place} over the new ones."
    )
}

/// The receipt of a start over as `--json` says it.
fn started_over_json(pipeline_id: &str, stream: &str, place: &str, warning: &str) -> Value {
    serde_json::json!({
        "pipeline_id": pipeline_id,
        "stream": clyote_core::commit::stream_label(stream),
        "reset": true,
        "starts_over": true,
        "recorded_place": place,
        "warning": warning,
    })
}

/// A reset with no `--yes` and no terminal to ask at: a usage error that names the option, as for
/// every command that asks first.
fn unasked(json: bool) -> ExitCode {
    const CODE: &str = "CLY-STATE-RESET-CONFIRMATION-REQUIRED";
    let message = format!(
        "`{} reset state` asks first, and there is no terminal to ask at: pass --yes, or --plan \
         to see what it would do.",
        clyote_core::product::command::CLI
    );
    if json {
        eprintln!(
            "{}",
            serde_json::json!({"error": "usage", "code": CODE, "message": message})
        );
    } else {
        eprintln!(
            "{}",
            clyote_runtime::view::refusal(&format!("error: {message} ({CODE})"))
        );
    }
    ExitCode::from(EXIT_USAGE)
}

/// The receipt of a reset as `--json` says it. `cleared` is null when the reset had already been
/// applied under this audit ID.
fn reset_json(receipt: &clyote_core::commit::StateResetReceipt) -> serde_json::Value {
    let cleared = receipt.cleared.as_ref().map(|cleared| {
        serde_json::json!({
            "cursor": cleared.cursor,
            "external_table": cleared.external_table,
            "identity": cleared.identity.as_ref().map(|identity| serde_json::json!({
                "schema": identity.schema,
                "format": identity.format,
            })),
        })
    });
    serde_json::json!({
        "pipeline_id": receipt.audit.pipeline_id,
        "stream": clyote_core::commit::stream_label(&receipt.audit.stream_key),
        "reset": true,
        "starts_over": false,
        "pointer_generation": receipt.pointer_generation,
        "reset_id": receipt.audit.reset_id,
        "cleared": cleared,
        "warning": REPLAY_WARNING,
    })
}

/// The code a refusal starts with, and what follows it.
fn code_and_message(error: &str) -> (&str, &str) {
    let (first, rest) = error.split_once(char::is_whitespace).unwrap_or((error, ""));
    let code = first.trim_end_matches(':');
    (code, rest.trim())
}

fn failed(error: &str, json: bool) -> ExitCode {
    let (code, message) = code_and_message(error);
    if json {
        let mut value = serde_json::json!({ "code": code });
        if !message.is_empty() {
            value["message"] = serde_json::json!(message);
        }
        eprintln!("{}", clyote_core::diagnostic_registry::with_hint(value));
    } else {
        eprintln!(
            "{}",
            clyote_runtime::view::failure_lines(code, format!("State reset failed: {error}"))
        );
    }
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
        Ok(None) => return Err(never_ran(&loaded.pipeline_id, None, args).into()),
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
    .ok_or_else(|| never_ran(&loaded.pipeline_id, Some(control.location()), args))?;
    Ok(resolve_stream(&args.stream, selected(loaded), &pointer)?)
}

fn selected(loaded: &ValidatedConfiguration) -> impl Iterator<Item = String> {
    loaded
        .plan
        .selected_stream_descriptors()
        .into_iter()
        .map(|stream| stream.stream_key)
}

/// The code of a reset of one stream where the whole Pipeline would have to start over.
const START_OVER_REQUIRED: &str = "CLY-STATE-RESET-START-OVER-REQUIRED";
/// The code of a start over of a Pipeline whose records are where its document points.
const START_OVER_NOT_NEEDED: &str = "CLY-STATE-RESET-START-OVER-NOT-NEEDED";

/// [`moved_from`], refused where what would happen is not what was asked for: resetting one stream
/// and starting the whole Pipeline over are two different consents.
fn consented_move(
    args: &ResetStateArgs,
    loaded: &ValidatedConfiguration,
    control: &mut ControlHandle,
    adopt: bool,
) -> Result<Option<Moved>, Cow<'static, str>> {
    // Looked at without a write first: nothing changes before the consent is known to fit.
    let mut moved = moved_from(args, loaded, control, false)?;
    let ask_lost = moved.is_none() && args.start_over;
    if ask_lost {
        moved = lost_from(args, loaded, control, false)?;
    }
    if moved.is_none() && args.start_over {
        // Records where the document points that are of other data are refused here, and that is
        // what to say: a start over would not be of this Pipeline's records.
        clyote_core::commit::read_pointer_snapshot(
            control,
            &loaded.pipeline_id,
            Duration::from_secs(10),
        )
        .map_err(|error| state_commit_error(&error))?;
    }
    asked_for(
        moved.as_ref().map(|moved| moved.place.as_str()),
        args.start_over,
    )?;
    match moved {
        Some(_) if adopt && ask_lost => lost_from(args, loaded, control, true),
        Some(_) if adopt => moved_from(args, loaded, control, true),
        other => Ok(other),
    }
}

/// Refuse a `--start-over` that does not fit: `moved_from` is the place the records were left in,
/// when they are not where the document points.
fn asked_for(moved_from: Option<&str>, start_over: bool) -> Result<(), String> {
    match (moved_from, start_over) {
        (Some(place), false) => Err(format!(
            "{START_OVER_REQUIRED}: the control records of this Pipeline are recorded in {place}, \
             not where its document points now, so one stream cannot be reset. Write that control \
             block again, or start the whole Pipeline over with --start-over. Nothing was reset."
        )),
        (None, true) => Err(format!(
            "{START_OVER_NOT_NEEDED}: the control records of this Pipeline are where its document \
             points, so there is nothing to start over: leave --start-over out to reset the stream. \
             Nothing was reset."
        )),
        _ => Ok(()),
    }
}

/// Where the records of a Pipeline that has to start over were left, or lost from.
struct Moved {
    place: String,
    /// The key of the stream that was named.
    stream: String,
    /// The records are not there any more.
    lost: bool,
}

/// What a store is asked about the records of one pipeline ID: the place they were made in,
/// when a start over is what makes the next run go on. With `true` it adopts the place the
/// document names.
type Ask = fn(
    &mut ControlHandle,
    &str,
    Option<&str>,
    bool,
    Duration,
) -> Result<Option<String>, clyote_core::commit::CommitError>;

/// The place the control records of the Pipeline were made in, when its document now points
/// somewhere with none. With `adopt` the records beside the data, those of its stages included,
/// then name the place the document does and list the old one as left, so the next run starts
/// from the beginning there. A left place that still holds a pointer is refused.
fn moved_from(
    args: &ResetStateArgs,
    loaded: &ValidatedConfiguration,
    control: &mut ControlHandle,
    adopt: bool,
) -> Result<Option<Moved>, Cow<'static, str>> {
    let timeout = Duration::from_secs(10);
    let ask: Ask = CommitControlPort::recorded_elsewhere;
    let Some(place) = ask(control, &loaded.pipeline_id, None, false, timeout)
        .map_err(|error| state_commit_error(&error))?
    else {
        return Ok(None);
    };
    let stream = known_stream(args, loaded)?;
    // Every stage is asked before anything changes, so that one that is refused leaves the
    // whole Pipeline where it was.
    let stages = stage_records(args, loaded);
    for (id, prefix) in &stages {
        ask(control, id, prefix.as_deref(), false, timeout)
            .map_err(|error| state_commit_error(&error))?;
    }
    if adopt {
        // The stages first: a reset that stops half way finds the Pipeline still to be moved
        // and is run again.
        for (id, prefix) in &stages {
            ask(control, id, prefix.as_deref(), true, timeout)
                .map_err(|error| state_commit_error(&error))?;
        }
        ask(control, &loaded.pipeline_id, None, true, timeout)
            .map_err(|error| state_commit_error(&error))?;
    }
    Ok(Some(Moved {
        place,
        stream,
        lost: false,
    }))
}

/// The place the control records of the Pipeline, or of one of its stages, are lost from: the
/// document still points there, and there are none. With `adopt` the records beside the data no
/// longer say something was committed, so the next run starts those from the beginning.
fn lost_from(
    args: &ResetStateArgs,
    loaded: &ValidatedConfiguration,
    control: &mut ControlHandle,
    adopt: bool,
) -> Result<Option<Moved>, Cow<'static, str>> {
    let timeout = Duration::from_secs(10);
    let ask: Ask = CommitControlPort::records_lost;
    let mut records = stage_records(args, loaded);
    records.push((loaded.pipeline_id.clone(), None));
    let mut lost = None;
    for (id, prefix) in &records {
        if let Some(place) = ask(control, id, prefix.as_deref(), false, timeout)
            .map_err(|error| state_commit_error(&error))?
        {
            lost = Some(place);
        }
    }
    let Some(place) = lost else {
        return Ok(None);
    };
    let stream = known_stream(args, loaded)?;
    if adopt {
        // The Pipeline last, as for a move.
        for (id, prefix) in &records {
            ask(control, id, prefix.as_deref(), true, timeout)
                .map_err(|error| state_commit_error(&error))?;
        }
    }
    Ok(Some(Moved {
        place,
        stream,
        lost: true,
    }))
}

/// The key of the stream that was named: a mistyped one drops nothing.
fn known_stream(
    args: &ResetStateArgs,
    loaded: &ValidatedConfiguration,
) -> Result<String, Cow<'static, str>> {
    let known: BTreeSet<String> = selected(loaded).collect();
    match clyote_core::commit::find_stream_key(&args.stream, known.iter().map(String::as_str)) {
        Ok(Some(stream)) => Ok(stream),
        _ => Err(format!(
            "{STREAM_UNKNOWN}: the pipeline does not select stream `{}`, so nothing was reset.",
            args.stream
        )
        .into()),
    }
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

/// The refusal of a Pipeline with nothing committed: the code, then the sentence every command
/// says.
fn never_ran(pipeline_id: &str, location: Option<&str>, args: &ResetStateArgs) -> String {
    let said =
        clyote_runtime::pipeline_arg::never_ran(pipeline_id, location, args.pipeline.as_deref());
    format!("pipeline_not_found: {said}")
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
