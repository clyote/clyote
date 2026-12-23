//! `parallel` of a run: what `--parallel`, or the Pipeline's `extract.parallel`, asks for, and the
//! one notice of what is still read or written one at a time.
use std::path::Path;
use std::process::ExitCode;

use clyote_core::ValidatedConfiguration;
use clyote_core::execution::ConcurrencyHold;
use clyote_runtime::exit::EXIT_USAGE;
use clyote_runtime::result::Console;
use clyote_runtime::view;
use serde_json::json;

use super::log;

/// The reason of a notice about the writes alone.
const DESTINATION_IN_TURN: &str = "destination_in_turn";

/// What a run reads or writes one at a time, or fewer at once than asked.
pub(crate) struct Held {
    /// The one sentence that says what and why.
    pub(crate) text: String,
    /// The closed token of the reason, as the event names it.
    pub(crate) reason: &'static str,
}

/// `--parallel` (`flag`), else the `extract.parallel` of the Pipeline at `pipeline`. A document
/// that cannot be read asks for nothing here: the load that follows says why it cannot.
pub(crate) fn asked(pipeline: Option<&Path>, flag: Option<u32>) -> Option<usize> {
    flag.and_then(|number| usize::try_from(number).ok())
        .or_else(|| {
            let document = clyote_core::read_document_value(pipeline?, "pipeline").ok()?;
            clyote_core::parallel::of(&document)
        })
}

/// Sets `asked` on a loaded Pipeline, after its resources: the requests to its source and the
/// files written to its destination at once. What still goes one at a time comes back.
pub(crate) fn apply(loaded: &mut ValidatedConfiguration, asked: usize) -> Option<Held> {
    let reads = loaded.plan.set_request_concurrency(asked);
    loaded.write_parallelism = reads.asked;
    let mut clauses: Vec<String> = reads.held().into_iter().collect();
    clauses.extend(writes_in_turn(loaded).filter(|_| reads.asked > 1));
    if clauses.is_empty() {
        return None;
    }
    Some(Held {
        text: format!("extract: parallel {}: {}.", reads.asked, clauses.join("; ")),
        reason: reads
            .hold
            .map_or(DESTINATION_IN_TURN, ConcurrencyHold::code),
    })
}

/// Why the files of this run are written one at a time however many are asked for. Only an object
/// store stages a run's files before the one commit, so only there can they be written at once,
/// and there a deduplicated write merges them in turn.
fn writes_in_turn(loaded: &ValidatedConfiguration) -> Option<String> {
    let runtime = clyote_core::destinations::runtime(&loaded.destination_type)?;
    if !runtime.opens_store() {
        return Some(format!(
            "the {} destination is written one part at a time",
            loaded.destination_type
        ));
    }
    let deduplicates = loaded
        .plan
        .selected_destination_write_modes()
        .iter()
        .any(|mode| mode.is_deduplicated());
    deduplicates.then(|| "a deduplicated write is written one part at a time".to_owned())
}

/// Says the notice of a run: a line to a person at a terminal, else an event.
pub(crate) fn say(
    console: &mut dyn Console,
    held: &Held,
    process_context: bool,
    pipeline_id: &str,
) {
    if view::for_people() && !view::for_logs() && process_context {
        console.err(&format!("Notice: {}", held.text));
    } else {
        log::emit(&json!({
            "severity": "WARNING",
            "message": clyote_core::product::event::PARALLEL_ADJUSTED,
            "pipeline_id": pipeline_id,
            "reason": held.reason,
            "notice": held.text,
        }));
    }
}

/// Refuses options that do not go together, as the command line parser refuses its own: exit
/// code 64 and, with `--json`, the usage object.
pub(crate) fn usage(console: &mut dyn Console, json: bool, message: &str) -> ExitCode {
    ExitCode::from(usage_code(console, json, message))
}

/// [`usage`], for a caller that answers with the exit code.
pub(crate) fn usage_code(console: &mut dyn Console, json: bool, message: &str) -> u8 {
    if json {
        console.err(&json!({"error": "usage", "message": message}).to_string());
    } else {
        console.err(&clyote_runtime::view::refusal(&format!("error: {message}")));
    }
    EXIT_USAGE
}
