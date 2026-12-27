//! `clyote reset state`: release the committed state of one stream, or with `--start-over` start a
//! Pipeline over after its control records moved.
use clyote_core::ValidatedConfiguration;
use clyote_core::commit::{CommitControlPort, CommitError, CommitPointer};
use clyote_core::destinations::{ControlAccess, ControlHandle, DestinationStore};
use clyote_core::transform::{Tool, stages};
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
    /// in another place or are gone (`CLY-CONTROL-MOVED`). Name the Pipeline alone.
    #[arg(long)]
    pub(crate) start_over: bool,
}

/// Whether the person at the terminal typed `name` back, the stream of a reset or the Pipeline of
/// a start over; `None` without a terminal.
fn typed_back(name: &str, start_over: bool) -> Option<bool> {
    use clyote_runtime::consent::{Answer, Expect, answer};
    let question = if start_over {
        format!(
            "This starts the whole Pipeline over: every stream and stage reads from the beginning \
             where the document now points, and any records in a former place are left behind. \
             Type the Pipeline name {name} to start over:"
        )
    } else {
        format!(
            "This releases the committed state of stream {name}; its source data may be read \
             and written again. Type the stream name to reset it:"
        )
    };
    match answer(&question, Expect::Word(name)) {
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
        return plan(&args, json);
    }
    let answer = if args.yes {
        Some(true)
    } else if args.start_over {
        match load(&args) {
            Ok(loaded) => typed_back(&loaded.pipeline_id, true),
            Err(error) => return failed(&error, json),
        }
    } else {
        typed_back(&args.stream, false)
    };
    let Some(confirmed) = answer else {
        return unasked(json);
    };
    let result = reset_state_with(&args, confirmed, || {
        let (loaded, mut control) = open_state(&args, ControlAccess::ReadWrite)?;
        if let Some(moved) = consented_move(&args, &loaded, &mut control, true)? {
            return Ok(Reset::StartedOver {
                pipeline_id: loaded.pipeline_id,
                moved,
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
        Ok(Reset::StartedOver { pipeline_id, moved }) if json => {
            outln!("{}", started_over_json(&pipeline_id, &moved));
            ExitCode::from(EXIT_SUCCESS)
        }
        Ok(Reset::StartedOver { moved, .. }) => {
            eprintln!("Warning: {}", start_over_warning(&moved));
            outln!("{}", started_over_line(&moved));
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(error) => failed(&error, json),
    }
}

/// What `--plan` says. The plan is refused where the reset would be: it reads the records and
/// writes nothing.
fn plan(args: &ResetStateArgs, json: bool) -> ExitCode {
    let planned = scope(args).and_then(|()| {
        let (loaded, mut control) = open_state(args, ControlAccess::ReadOnly)?;
        if let Some(moved) = consented_move(args, &loaded, &mut control, false)? {
            return Ok((loaded.pipeline_id, String::new(), Some(moved)));
        }
        let stream = stream_state(args, &loaded, &mut control)?;
        Ok((loaded.pipeline_id, stream, None))
    });
    match planned {
        Ok((pipeline_id, _, Some(moved))) if json => {
            let mut said = serde_json::json!({
                "pipeline_id": pipeline_id,
                "plan": true,
                "reset": false,
                "starts_over": true,
                "recorded_place": moved.place,
            });
            if !moved.only_stages.is_empty() {
                said["stages"] = serde_json::json!(moved.only_stages);
            }
            outln!("{said}");
            ExitCode::from(EXIT_SUCCESS)
        }
        Ok((pipeline_id, stream, None)) if json => {
            outln!(
                "{}",
                serde_json::json!({
                    "pipeline_id": pipeline_id,
                    "stream": clyote_core::commit::stream_label(&stream),
                    "plan": true,
                    "reset": false,
                    "starts_over": false,
                })
            );
            ExitCode::from(EXIT_SUCCESS)
        }
        Ok((_, _, Some(moved))) => {
            outln!(
                "Would start {} over: its control records are recorded in {}. Nothing was written.",
                restarted(&moved.only_stages),
                moved.place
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
    }
}

/// What a reset did.
#[derive(Debug, PartialEq)]
enum Reset {
    /// The cursor of a stream was released.
    Released(Box<clyote_core::commit::StateResetReceipt>),
    /// Records are in another place than the document now names, or are not there any more. The
    /// records beside the data now name the place the document does, and say that nothing was
    /// committed there.
    StartedOver { pipeline_id: String, moved: Moved },
}

/// What starts over: the Pipeline, or only the stages whose records moved or are gone.
fn restarted(only_stages: &[String]) -> String {
    if only_stages.is_empty() {
        return "this Pipeline".to_owned();
    }
    let named = only_stages
        .iter()
        .map(|stage| format!("`{stage}`"))
        .collect::<Vec<_>>()
        .join(", ");
    let noun = if only_stages.len() == 1 {
        "stage"
    } else {
        "stages"
    };
    format!("{noun} {named}")
}

/// What a start over prints once it is done.
fn started_over_line(moved: &Moved) -> String {
    let next = format!(
        "The next run of {} starts from the beginning. Its control records were in {}{}.",
        restarted(&moved.only_stages),
        moved.place,
        if moved.lost { " and are gone" } else { "" }
    );
    if moved.only_stages.is_empty() {
        next
    } else {
        format!(
            "{next} The Pipeline's own records are as they were, so its streams keep their state."
        )
    }
}

/// What a start over says of the records it leaves where they are, or of those that are gone.
fn start_over_warning(moved: &Moved) -> String {
    let mut said = if moved.lost {
        format!(
            "`ops clean` removes the data that only the lost records named, once a run has \
             committed; until then a reader of the files may see rows twice. Do not restore the \
             former records in {} over the new ones.",
            moved.place
        )
    } else {
        format!(
            "`ops clean` removes the data that only the records in {} name, once a run has \
             committed. They are still there and are stale: a run or `ops clean` pointed back at \
             them is refused.",
            moved.place
        )
    };
    if moved.enrich_left {
        said.push_str(
            " The answers `clyote enrich` paid for and what it spent stay in that place too: \
             before the next run, copy what is under `_clyote/control/enrich/` there to the new \
             place, or the run pays for those answers again and `budget.max_tokens` counts from \
             less than was spent.",
        );
    }
    if moved.flat_parts {
        said.push_str(
            " With `layout: flat_parts`, move the published folder of each stream away before \
             that run: a folder that still holds parts is not published into.",
        );
    }
    said
}

/// The receipt of a start over as `--json` says it.
fn started_over_json(pipeline_id: &str, moved: &Moved) -> Value {
    let mut said = serde_json::json!({
        "pipeline_id": pipeline_id,
        "reset": true,
        "starts_over": true,
        "recorded_place": moved.place,
        "warning": start_over_warning(moved),
    });
    if !moved.only_stages.is_empty() {
        said["stages"] = serde_json::json!(moved.only_stages);
    }
    said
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

/// The refusal of a Pipeline or a stage that did not load.
fn not_loaded(failure: &clyote_core::ValidationFailure) -> Cow<'static, str> {
    let code = clyote_runtime::load::operator_configuration_code(failure);
    if let Some(diagnostic) = failure.0.iter().find(|diagnostic| diagnostic.code == code) {
        return Cow::Owned(format!("{code}: {}", diagnostic.message));
    }
    match clyote_runtime::load::settings_cause(failure) {
        Some(cause) => Cow::Owned(format!("{code}: {cause}")),
        None => Cow::Borrowed(code),
    }
}

/// The Pipeline of the reset.
fn load(args: &ResetStateArgs) -> Result<ValidatedConfiguration, Cow<'static, str>> {
    super::load_pipeline(args.pipeline.as_deref()).map_err(|failure| not_loaded(&failure))
}

/// The Pipeline of the reset and its control store.
fn open_state(
    args: &ResetStateArgs,
    access: ControlAccess,
) -> Result<(ValidatedConfiguration, ControlHandle), Cow<'static, str>> {
    use clyote_core::destinations::{ControlOpenError, ControlRequest};
    let loaded = load(args)?;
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
    let mut stages = stage_records(args, loaded);
    // The stages with a destination of their own are reached by a start over alone.
    if args.start_over {
        stages.append(&mut own_stores(args)?);
    }
    // Looked at without a write first: nothing changes before the consent is known to fit.
    let moved = moved_from(args, loaded, control, &mut stages, false)?;
    asked_for(
        moved.as_ref().map(|moved| moved.place.as_str()),
        args.start_over,
        &loaded.pipeline_id,
    )?;
    match moved {
        Some(_) if adopt => moved_from(args, loaded, control, &mut stages, true),
        other => Ok(other),
    }
}

/// Refuse a `--start-over` that does not fit: `moved_from` is the place the records were left in,
/// when they are not where the document points.
fn asked_for(moved_from: Option<&str>, start_over: bool, pipeline_id: &str) -> Result<(), String> {
    match (moved_from, start_over) {
        (Some(place), false) => Err(format!(
            "{START_OVER_REQUIRED}: the control records of this Pipeline are recorded in {place}, \
             not where its document points now, so one stream cannot be reset. Write that control \
             block again, or start the whole Pipeline over with `{} reset state {pipeline_id} \
             --start-over`. Nothing was reset.",
            clyote_core::product::command::CLI
        )),
        (None, true) => Err(format!(
            "{START_OVER_NOT_NEEDED}: the control records of this Pipeline are where its document \
             points, so there is nothing to start over. To reset one stream, name it as \
             PIPELINE.STREAM without --start-over. Nothing was reset."
        )),
        _ => Ok(()),
    }
}

/// Where the records of what has to start over were left, or lost from.
#[derive(Debug, PartialEq)]
struct Moved {
    place: String,
    /// The stages that start over, when the Pipeline's own records are as they were; empty when
    /// the Pipeline starts over.
    only_stages: Vec<String>,
    /// A destination that starts over publishes readable folders.
    flat_parts: bool,
    /// Nothing was left anywhere: the records are gone from where the document points.
    lost: bool,
    /// What an enrich stage that starts over kept stays in a place its next run does not read.
    enrich_left: bool,
}

/// The place the control records were made in, when a document now points somewhere with none; with
/// `--start-over`, also the place they are gone from. With `adopt` the records beside the data,
/// those of the stages included, then name the place the document does, list a former one as left
/// and say that nothing was committed, so the next run starts from the beginning. A left place that
/// still holds a pointer is refused, and so is a pointer of other data.
fn moved_from(
    args: &ResetStateArgs,
    loaded: &ValidatedConfiguration,
    control: &mut ControlHandle,
    stages: &mut [StageRecords],
    adopt: bool,
) -> Result<Option<Moved>, Cow<'static, str>> {
    let failed = |error: CommitError| state_commit_error(&error);
    // The Pipeline's records lie where its store looks: no other prefix.
    let pipeline_ids = std::slice::from_ref(&loaded.pipeline_id);
    let own_prefix = [None];
    let pipeline =
        restarts(control, pipeline_ids, &own_prefix, args.start_over, false).map_err(failed)?;
    if pipeline.is_some() && !args.start_over {
        // A mistyped stream is said to be one, not offered a start over.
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
    }
    // A reset of one stream that did not move asks nothing of the stages.
    let stages: &mut [StageRecords] = match &pipeline {
        None if !args.start_over => &mut [],
        _ => stages,
    };
    // Everything is asked before anything changes, so that what is refused leaves the whole
    // Pipeline where it was.
    let mut found = Vec::new();
    for stage in stages.iter_mut() {
        let store = asked_of(&mut stage.store, control);
        if args.start_over {
            refuse_other_data(store, &stage.ids, &stage.prefixes).map_err(failed)?;
        }
        let restart =
            restarts(store, &stage.ids, &stage.prefixes, args.start_over, false).map_err(failed)?;
        if let Some((place, lost)) = restart {
            found.push((stage.stage.clone(), place, lost, stage.flat_parts));
        }
    }
    if args.start_over {
        refuse_other_data(control, pipeline_ids, &own_prefix).map_err(failed)?;
    }
    let Some(place) = pipeline
        .iter()
        .map(|(place, _)| place)
        .chain(found.iter().map(|(_, place, ..)| place))
        .next()
        .cloned()
    else {
        return Ok(None);
    };
    if adopt {
        // The stages first: a reset that stops half way finds the Pipeline still to be moved
        // and is run again.
        for stage in stages.iter_mut() {
            let store = asked_of(&mut stage.store, control);
            restarts(store, &stage.ids, &stage.prefixes, args.start_over, true).map_err(failed)?;
        }
        if pipeline.is_some() {
            restarts(control, pipeline_ids, &own_prefix, args.start_over, true).map_err(failed)?;
        }
    }
    let lost = pipeline
        .iter()
        .map(|(_, lost)| *lost)
        .chain(found.iter().map(|(_, _, lost, _)| *lost))
        .all(|lost| lost);
    let flat_parts = (pipeline.is_some() && publishes_folders(&loaded.destination_bytes))
        || found.iter().any(|(.., flat_parts)| *flat_parts);
    let mut only_stages: Vec<String> = Vec::new();
    if pipeline.is_none() {
        only_stages.extend(found.into_iter().map(|(stage, ..)| stage));
    }
    // Beside the data is where the next run of an enrich stage still looks; another control
    // place is not.
    let enrich_left = !lost
        && place != clyote_core::commit::DESTINATION_PLACE
        && starts_an_enrich_stage(args, &only_stages);
    Ok(Some(Moved {
        place,
        only_stages,
        flat_parts,
        lost,
        enrich_left,
    }))
}

/// Whether one of the stages that start over is an enrich stage; `only_stages` empty means all.
fn starts_an_enrich_stage(args: &ResetStateArgs, only_stages: &[String]) -> bool {
    pipeline_value(args).is_some_and(|(_, document)| {
        staged(&document).iter().any(|stage| {
            stage.tool == Tool::Enrich
                && (only_stages.is_empty() || only_stages.contains(&stage.stage))
        })
    })
}

/// What has to start over of the records of `ids`, which lie under one of `prefixes` in the store
/// behind `port`: the place they were made in, and whether they are gone from it rather than left
/// behind. Gone records are looked for only with `ask_lost`. With `adopt` the records beside the
/// data then say that the next run starts from the beginning.
fn restarts(
    port: &mut dyn CommitControlPort,
    ids: &[String],
    prefixes: &[Option<String>],
    ask_lost: bool,
    adopt: bool,
) -> Result<Option<(String, bool)>, CommitError> {
    let timeout = Duration::from_secs(10);
    let mut found = None;
    for id in ids {
        for prefix in prefixes {
            let prefix = prefix.as_deref();
            if let Some(place) = port.recorded_elsewhere(id, prefix, adopt, timeout)? {
                found.get_or_insert((place, false));
            } else if ask_lost && let Some(place) = port.records_lost(id, prefix, adopt, timeout)? {
                found.get_or_insert((place, true));
            }
        }
    }
    Ok(found)
}

/// Refuse a start over where a commit pointer of one of `ids` has no record beside this data: it
/// is of other data.
fn refuse_other_data(
    port: &mut dyn CommitControlPort,
    ids: &[String],
    prefixes: &[Option<String>],
) -> Result<(), CommitError> {
    for id in ids {
        port.refuse_other_data(id, prefixes, Duration::from_secs(10))?;
    }
    Ok(())
}

/// Whether the committed tables of a destination document are published as files.
fn publishes_folders(destination: &[u8]) -> bool {
    clyote_core::destinations::destination_document(destination)
        .is_some_and(|document| clyote_core::destinations::declares_data_folders(&document))
}

/// One stage of the Pipeline document, as a start over looks for its records.
#[derive(Debug, PartialEq)]
struct Staged {
    tool: Tool,
    stage: String,
    /// It names a destination of its own, so its records are with that one.
    own_destination: bool,
    /// The pipeline IDs it keeps records under: its own and one for each output table.
    ids: Vec<String>,
    /// `/output/prefix`, when it writes under one.
    output_prefix: Option<String>,
}

fn staged(document: &Value) -> Vec<Staged> {
    Tool::ALL
        .into_iter()
        .flat_map(|tool| {
            stages(document, tool).into_iter().map(move |stage| {
                let outputs = stage.value["outputs"].as_object().into_iter().flatten();
                Staged {
                    tool,
                    stage: stage.id.to_owned(),
                    own_destination: stage.value.get("destination").is_some(),
                    ids: std::iter::once(stage.id.to_owned())
                        .chain(outputs.map(|(table, _)| format!("{}--{table}", stage.id)))
                        .collect(),
                    output_prefix: stage
                        .value
                        .pointer("/output/prefix")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                }
            })
        })
        .collect()
}

/// The destination prefixes records may lie under: that of the store asked (`None`), the
/// destination's, the bucket root and the one the stage writes under.
fn record_prefixes(destination: &str, output: Option<&str>) -> Vec<Option<String>> {
    let mut prefixes = vec![None, Some(destination.to_owned()), Some(String::new())];
    if let Some(prefix) = output {
        prefixes.push(Some(prefix.to_owned()));
    }
    prefixes
}

/// The Pipeline document of the reset, with its path; a file that cannot be read has no stages.
fn pipeline_value(args: &ResetStateArgs) -> Option<(&std::path::Path, Value)> {
    let path = args.pipeline.as_deref()?;
    let document = clyote_core::read_document_value(path, "pipeline").ok()?;
    Some((path, document))
}

/// Where the records of one stage may be.
struct StageRecords {
    stage: String,
    /// The store of the stage's own destination; `None` for the Pipeline's.
    store: Option<DestinationStore>,
    ids: Vec<String>,
    prefixes: Vec<Option<String>>,
    flat_parts: bool,
}

/// The store the records of a stage are asked of: its own, or `control`, the Pipeline's.
fn asked_of<'a>(
    own: &'a mut Option<DestinationStore>,
    control: &'a mut ControlHandle,
) -> &'a mut dyn CommitControlPort {
    match own {
        Some(own) => own,
        None => control,
    }
}

/// The stages that keep their records in the Pipeline's own store, with every pipeline ID each
/// keeps them under and each prefix they may lie under. A stage with a destination of its own is
/// not one of them ([`own_stores`]).
fn stage_records(args: &ResetStateArgs, loaded: &ValidatedConfiguration) -> Vec<StageRecords> {
    let Some((_, document)) = pipeline_value(args) else {
        return Vec::new();
    };
    let configured = clyote_core::destinations::destination_document(&loaded.destination_bytes)
        .and_then(|destination| destination.get("prefix")?.as_str().map(str::to_owned))
        .unwrap_or_default();
    let flat_parts = publishes_folders(&loaded.destination_bytes);
    staged(&document)
        .into_iter()
        .filter(|stage| !stage.own_destination)
        .map(|stage| StageRecords {
            prefixes: record_prefixes(&configured, stage.output_prefix.as_deref()),
            stage: stage.stage,
            store: None,
            ids: stage.ids,
            flat_parts,
        })
        .collect()
}

/// The stores of the stages that name a destination of their own, opened as a run opens them, for
/// the types whose `control` block moves their records: the others keep no record beside the data.
fn own_stores(args: &ResetStateArgs) -> Result<Vec<StageRecords>, Cow<'static, str>> {
    use clyote_core::destinations::{StoreAccess, StoreRefusal, StoreRequest};
    let Some((path, document)) = pipeline_value(args) else {
        return Ok(Vec::new());
    };
    let secrets = || -> Result<Box<dyn clyote_core::execution::SecretBackend>, &'static str> {
        super::composition::secrets()
            .map(|secrets| Box::new(secrets) as _)
            .map_err(|_| "CLY-SECRET-BACKEND-UNAVAILABLE")
    };
    let mut stores = Vec::new();
    for stage in staged(&document) {
        if !stage.own_destination {
            continue;
        }
        let loaded = clyote_core::load_stage(path, stage.tool, Some(&stage.stage))
            .map_err(|failure| not_loaded(&failure))?;
        let moves = clyote_core::destinations::registered(&loaded.destination_type)
            .is_some_and(|registered| registered.contract.takes_control_block());
        let runtime = clyote_core::destinations::runtime(&loaded.destination_type)
            .filter(|runtime| moves && runtime.opens_store());
        let (Some(runtime), Some(destination)) = (runtime, loaded.plan.destination()) else {
            continue;
        };
        let request = StoreRequest {
            destination_bytes: &loaded.destination_bytes,
            bucket: &destination.bucket,
            prefix: &destination.prefix,
            access: StoreAccess::ExistingOnly,
            secrets: &secrets,
        };
        let store = match runtime.open_store(request) {
            Ok(Some(store)) => store,
            Ok(None) | Err(StoreRefusal::Unsupported) => continue,
            Err(StoreRefusal::Failed(code)) => {
                return Err(format!(
                    "{code}: the destination of stage `{}` could not be opened, so nothing was \
                     reset.",
                    stage.stage
                )
                .into());
            }
        };
        stores.push(StageRecords {
            prefixes: record_prefixes(&destination.prefix, stage.output_prefix.as_deref()),
            stage: stage.stage,
            store: Some(store),
            ids: stage.ids,
            flat_parts: publishes_folders(&loaded.destination_bytes),
        });
    }
    Ok(stores)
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

/// A reset names one Pipeline document, and one stream or, with `--start-over`, none.
fn scope(args: &ResetStateArgs) -> Result<(), Cow<'static, str>> {
    let named = args
        .pipeline
        .as_ref()
        .is_some_and(|path| !path.as_os_str().is_empty());
    if !named || args.stream.is_empty() != args.start_over {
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
