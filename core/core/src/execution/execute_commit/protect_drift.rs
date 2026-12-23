//! Whether a run may write a stream whose committed rows were written under another `protect`
//! or another key, decided before any source request.
use crate::commit::{CommitError, CommittedOutput, WriteMode};
use crate::protect::{CODE_CHANGED, CODE_KEY_CHANGED};
use crate::schema_drift::{DriftDiagnostic, StreamDefinition, note_diagnostic};
use std::collections::BTreeSet;

/// Compare `before`, what the committed rows were written under, with `now`, what this run writes
/// under. `Ok(false)` when they are the same; `Ok(true)` when the run may go on and its protection
/// has to be recorded once it commits.
///
/// A run that changed `protect` and did not commit may have published rows under it, so while it is
/// pending this run either is that run again or takes the change from it too.
pub(super) fn check(
    stream: &str,
    mode: WriteMode,
    committed: &CommittedOutput,
    before: Option<&StreamDefinition>,
    now: &StreamDefinition,
    hashed_key: bool,
) -> Result<bool, CommitError> {
    let unprotected = StreamDefinition::default();
    let before = before.unwrap_or(&unprotected);
    let Some(pending) = &before.pending else {
        return compare(stream, mode, committed, before, now, hashed_key, false);
    };
    if pending.matches(now) {
        // After a reset the run goes on under any write mode. One that was taken by an
        // overwrite published nothing before its end, so another mode is compared afresh.
        if pending.reset || replaces(mode, committed) {
            return Ok(true);
        }
    } else {
        let unfinished = StreamDefinition {
            protect: pending.protect.clone(),
            protect_key_check: pending.protect_key_check.clone(),
            ..StreamDefinition::default()
        };
        compare(stream, mode, committed, &unfinished, now, hashed_key, true)?;
    }
    compare(stream, mode, committed, before, now, hashed_key, false)?;
    Ok(true)
}

/// Whether a run replaces every row the stream holds.
fn replaces(mode: WriteMode, committed: &CommittedOutput) -> bool {
    !committed.external && matches!(mode, WriteMode::Overwrite | WriteMode::OverwriteDeduped)
}

/// An overwrite of an object view replaces every row, so it takes any change; a view that a state
/// reset released takes one too, and keeps the rows it has. Anything else would leave the two in
/// one column, so it is refused. Another key alone leaves only the joins between old and new rows
/// broken and gets a warning, unless it would write a row twice: a hashed key field where rows are
/// matched on the key. `unfinished` says that `before` is of a run that did not commit.
fn compare(
    stream: &str,
    mode: WriteMode,
    committed: &CommittedOutput,
    before: &StreamDefinition,
    now: &StreamDefinition,
    hashed_key: bool,
    unfinished: bool,
) -> Result<bool, CommitError> {
    let fields_changed = before.protect != now.protect;
    if !fields_changed && before.protect_key_check == now.protect_key_check {
        return Ok(false);
    }
    let replaces = replaces(mode, committed);
    let matches_rows = committed.external
        || matches!(mode, WriteMode::AppendDeduped | WriteMode::OverwriteDeduped);
    let note = |code: &str, field: String, outcome: &str, message: String, action: String| {
        note_diagnostic(DriftDiagnostic {
            code: code.to_owned(),
            class: "protect".to_owned(),
            stream: stream.to_owned(),
            field,
            old_type: None,
            new_type: None,
            outcome: outcome.to_owned(),
            message,
            action,
        });
    };
    let allowed = replaces || committed.released;
    let refusal = if allowed {
        None
    } else if fields_changed {
        Some(format!(
            "protect {} ({})",
            if unfinished {
                "differs from that of a run that did not finish and may have written rows"
            } else {
                "changed since its rows were written"
            },
            differences(before, now)
        ))
    } else if hashed_key && matches_rows {
        Some(
            "protect_key changed and a hashed field is in the primary key, so rows would be written twice"
                .to_owned(),
        )
    } else {
        None
    };
    let field = if fields_changed {
        "protect"
    } else {
        "protect_key"
    }
    .to_owned();
    if let Some(refusal) = refusal {
        note(
            CODE_CHANGED,
            field,
            "refused",
            format!("Stream {stream}: {refusal}. Nothing was written."),
            format!(
                "{} the stream with {cli} reset state <pipeline> --stream {stream} and reload it, or write it under a new stream name.{}",
                if unfinished {
                    "Run again with the protect of that run, or reset"
                } else {
                    "Reset"
                },
                if committed.external {
                    " A reset leaves the rows already in the table, with their values."
                } else {
                    ""
                },
                cli = crate::product::binary::CLI,
            ),
        );
        return Err(CommitError::ProtectChanged);
    }
    if fields_changed {
        let message = if replaces {
            format!(
                "Stream {stream}: protect changed ({}). This overwrite replaces the rows; old versions of the table keep the original values.",
                differences(before, now)
            )
        } else {
            format!(
                "Stream {stream}: protect changed ({}) after a state reset. The rows written before keep the original values.",
                differences(before, now)
            )
        };
        note(CODE_CHANGED, field, "applied", message, String::new());
    } else {
        note(
            CODE_KEY_CHANGED,
            field,
            "applied",
            format!(
                "Stream {stream}: protect_key changed since the last committed run: values hashed from now on do not match the older rows."
            ),
            String::new(),
        );
    }
    Ok(true)
}

/// The paths whose action differs, each with what it was and what it is.
fn differences(before: &StreamDefinition, now: &StreamDefinition) -> String {
    let action = |definition: &StreamDefinition, path: &str| {
        definition
            .protect
            .get(path)
            .map_or_else(|| "not protected".to_owned(), Clone::clone)
    };
    before
        .protect
        .keys()
        .chain(now.protect.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|path| before.protect.get(*path) != now.protect.get(*path))
        .map(|path| format!("{path}: {} -> {}", action(before, path), action(now, path)))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/execute_commit/protect_drift_tests.rs"]
mod tests;
