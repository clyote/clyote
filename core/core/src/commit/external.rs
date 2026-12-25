//! External destinations: the terminal-record readers and expired-run hooks
//! they register, and their pointer publication.
use super::{
    ActiveRun, CasResult, CommitControlPort, CommitError, CommitPointer, CommittedRun,
    CursorCheckpoint, EvolutionProof, ExternalStreamView, ExternalTableRef, MAX_POINTER_BYTES,
    ManifestOutput, ObjectRef, RunManifest, SourceSyncMode, TerminalRunStatus, WriteMode, archive,
};
use crate::mapping::OutputIdentity;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// One external table published by a terminal run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalCommittedOutput {
    pub stream: String,
    pub identity: OutputIdentity,
    pub target: ExternalTableRef,
    pub mode: WriteMode,
    pub source_mode: SourceSyncMode,
    pub records: u64,
    /// Set by the adapter from [`super::external_evolution_proof`] when this append continues an
    /// evolved view. Never persisted: a pointer or a manifest does not carry it, and a document
    /// that does is read with the key ignored.
    #[serde(skip)]
    pub evolution: Option<EvolutionProof>,
}

/// Whether an append into the external view `previous` may write `output`: the same identity,
/// or the identity a proof shows `output` continues from. The target must be the same either way.
pub(super) fn external_view_accepts(
    previous: &ExternalStreamView,
    output: &ExternalCommittedOutput,
) -> bool {
    let identity_continues = previous.identity == output.identity
        || output.evolution.as_ref().is_some_and(|proof| {
            proof.from() == &previous.identity && proof.to() == &output.identity
        });
    identity_continues && previous.target == output.target
}

/// First path segments of the terminal records the core itself writes:
/// prepared GCS successes and failed or cancelled outcomes.
pub const BUILT_IN_TERMINAL_PREFIXES: &[&str] = &["commits", "outcomes", "maintenance"];

/// Result of a registered destination's expired-run recovery hook.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalRecovery {
    /// The destination published the expired attempt through the pointer.
    Committed,
    /// The attempt has durable destination state whose outcome must first be
    /// reconciled with the provider; generic recovery must not terminalize it.
    ReconciliationRequired,
    /// Nothing for this destination; continue with generic recovery.
    NotApplicable,
}

/// Terminal records a registered destination publishes at
/// `<record_prefix>/<pipeline_id>/<run_id>/<attempt_id>.json`, and its hook
/// into expired-run recovery. Registered through
/// [`crate::destinations::register`].
pub trait TerminalRecordReader: Send + Sync {
    /// First path segment of this destination's terminal records.
    fn record_prefix(&self) -> &'static str;
    /// Project a pointer-reachable, digest-verified terminal record.
    ///
    /// # Errors
    /// Returns `InvalidManifest` for a record that fails validation.
    fn run_manifest(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        pipeline_id: &str,
        run_id: &str,
    ) -> Result<RunManifest, CommitError>;
    /// Summarize a pointer-reachable, digest-verified terminal record.
    ///
    /// # Errors
    /// Returns `InvalidManifest` for a record that fails validation.
    fn run_status(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        pipeline_id: &str,
        run_id: &str,
    ) -> Result<TerminalRunStatus, CommitError>;
    /// Called for an expired active run of this destination type before
    /// generic recovery writes an abandoned outcome. `expired` is the pointer
    /// generation and active run the core observed; the hook must refuse
    /// without any effect when its own pointer read differs.
    ///
    /// # Errors
    /// Returns `ConcurrentModification` when the pointer moved on, and
    /// control-store and validation errors from the destination flow.
    fn recover_expired(
        &self,
        store: &mut dyn CommitControlPort,
        pipeline_id: &str,
        expired: &ExpiredRun<'_>,
        now: DateTime<Utc>,
        timeout: std::time::Duration,
    ) -> Result<ExternalRecovery, CommitError>;

    /// Share the caller's total history deadline and cancellation input with
    /// nested recovery effects. Existing adapters retain the bounded callback
    /// compatibility path; built-in adapters tighten/check every nested effect.
    #[allow(clippy::too_many_arguments)]
    fn recover_expired_with_history(
        &self,
        store: &mut dyn CommitControlPort,
        pipeline_id: &str,
        expired: &ExpiredRun<'_>,
        now: DateTime<Utc>,
        timeout: std::time::Duration,
        history: &mut super::HistoryReadContext<'_>,
    ) -> Result<ExternalRecovery, CommitError> {
        let result =
            self.recover_expired(store, pipeline_id, expired, now, history.timeout(timeout)?);
        history.complete(result)
    }
}

/// The expired attempt the core observed when it invoked a recovery hook.
#[derive(Clone, Copy, Debug)]
pub struct ExpiredRun<'a> {
    pub pointer_generation: u64,
    pub active: &'a ActiveRun,
}

impl ExpiredRun<'_> {
    /// Whether a freshly read pointer is still the one observed, with the same
    /// active attempt, owner, and fence.
    pub fn is_observed(&self, generation: u64, active: Option<&ActiveRun>) -> bool {
        generation == self.pointer_generation
            && active.is_some_and(|active| {
                active.run_id == self.active.run_id
                    && active.attempt_id == self.active.attempt_id
                    && active.owner == self.active.owner
                    && active.fence == self.active.fence
            })
    }
}

/// Whether a pointer terminal reference's first path segment names a record
/// written by the core or by a registered destination.
pub fn is_terminal_record_prefix(segment: &str) -> bool {
    BUILT_IN_TERMINAL_PREFIXES.contains(&segment)
        || crate::destinations::terminal_record_readers()
            .iter()
            .any(|reader| reader.record_prefix() == segment)
}

/// Fail closed on a destination type without a registered storage contract:
/// [`CommitError::AdapterNotCompiled`] when this build declared it not
/// compiled, otherwise [`CommitError::UnregisteredDestination`].
pub(crate) fn known_destination(destination_type: &str) -> Result<(), CommitError> {
    if crate::destinations::storage_contract(destination_type).is_some() {
        Ok(())
    } else if let Some(message) = crate::destinations::not_compiled(destination_type) {
        Err(CommitError::AdapterNotCompiled(message))
    } else {
        Err(CommitError::UnregisteredDestination)
    }
}

/// Fail closed on a terminal reference whose record prefix no one in this
/// process can read: skipping it could hide a committed run. A prefix of a
/// destination declared not compiled fails with
/// [`CommitError::AdapterNotCompiled`].
pub(crate) fn known_terminal_refs(references: &[ObjectRef]) -> Result<(), CommitError> {
    let readers = crate::destinations::terminal_record_readers();
    let unknown = references.iter().find_map(|reference| {
        let parts: Vec<_> = reference.path.split('/').collect();
        (parts.len() == 4
            && !BUILT_IN_TERMINAL_PREFIXES.contains(&parts[0])
            && !readers
                .iter()
                .any(|reader| reader.record_prefix() == parts[0]))
        .then_some(parts[0])
    });
    match unknown {
        None => Ok(()),
        Some(prefix) => Err(crate::destinations::not_compiled_prefix(prefix)
            .map_or(CommitError::UnregisteredDestination, |message| {
                CommitError::AdapterNotCompiled(message)
            })),
    }
}

pub(crate) fn terminal_record_reader(
    path: &str,
) -> Option<std::sync::Arc<dyn TerminalRecordReader>> {
    crate::destinations::terminal_record_readers()
        .into_iter()
        .find(|reader| {
            path.strip_prefix(reader.record_prefix())
                .is_some_and(|rest| rest.starts_with('/'))
        })
}

/// Advance one stream's cursor and view for a checkpoint that a destination
/// committed in its own transaction. The run stays active and no terminal
/// outcome or history entry is written; the final publication does both.
///
/// # Errors
/// [`CommitError::FencedOwner`] without an active run,
/// [`CommitError::AppendIdentityMismatch`] as the final publication reports it. A checkpoint of
/// another cursor identity replaces the stored one.
pub fn advance_external_checkpoint(
    pointer: &mut CommitPointer,
    output: &ExternalCommittedOutput,
    checkpoint: &CursorCheckpoint,
    now: DateTime<Utc>,
) -> Result<(), CommitError> {
    if !pointer.has_valid_schema_version() {
        return Err(CommitError::InvalidPointer);
    }
    if pointer.active_run.is_none() {
        return Err(CommitError::FencedOwner);
    }
    if !matches!(output.mode, WriteMode::Append | WriteMode::AppendDeduped)
        || output.source_mode != SourceSyncMode::Incremental
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    super::cursor_state::validate_checkpoint(checkpoint)?;
    let stream = &output.stream;
    if pointer
        .external_streams
        .get(stream)
        .is_some_and(|previous| !external_view_accepts(previous, output))
        || pointer
            .streams
            .get(stream)
            .is_some_and(|previous| previous.identity != output.identity)
    {
        return Err(CommitError::AppendIdentityMismatch);
    }
    // A checkpoint of another cursor identity or kind replaces the stored one (see
    // `prepare_incremental_inner`): the run holds the lease, and the rows stay. The checkpoint it
    // replaces is kept in the new one's `previous` slot when the cursor changed.
    let run_id = pointer
        .active_run
        .as_ref()
        .ok_or(CommitError::FencedOwner)?
        .run_id
        .clone();
    super::mark_metadata_published(pointer, &run_id, [stream.as_str()])?;
    super::advance_metadata_ordinal(pointer, &run_id, stream, output.records)?;
    super::begin_next_metadata_unit(pointer, &run_id, stream, now);
    pointer.external_streams.insert(
        stream.clone(),
        ExternalStreamView {
            identity: output.identity.clone(),
            target: output.target.clone(),
        },
    );
    pointer.streams.remove(stream);
    let replaced =
        super::carry_previous_cursor(pointer.cursor_states.get(stream), checkpoint.clone());
    pointer.cursor_states.insert(stream.clone(), replaced);
    Ok(())
}

/// What a destination that keeps the pointer in its own tables makes of the row it reads after
/// the answer to a commit was lost: `before` is the generation the commit replaced, `bytes` is
/// what it wrote, and `row` is the generation and bytes the pointer holds now. As for an object
/// store, the bytes say whether the commit landed: another writer reaches the same generation.
///
/// # Errors
/// [`CommitError::StoreFailure`] when the row is still at `before`: the commit did not land.
/// [`CommitError::FencedOwner`] when other bytes are at the generation the commit would have
/// written: another holder wrote the pointer. [`CommitError::OutcomeUnknown`] otherwise.
pub fn check_external_commit(
    row: Option<(u64, &[u8])>,
    before: u64,
    bytes: &[u8],
) -> Result<(), CommitError> {
    match row {
        Some((_, held)) if held == bytes => Ok(()),
        Some((generation, _)) if generation == before => Err(CommitError::StoreFailure),
        Some((generation, _)) if generation == before.saturating_add(1) => {
            Err(CommitError::FencedOwner)
        }
        _ => Err(CommitError::OutcomeUnknown),
    }
}

/// What the run holding the lease committed into a destination's own tables: the rows of each
/// stream and the cursor committed with them. A repair moves no live cursor, so it lists none.
pub(super) fn committed_rows(pointer: &CommitPointer) -> Vec<ManifestOutput> {
    let Some(active) = pointer.active_run.as_ref() else {
        return Vec::new();
    };
    pointer
        .external_streams
        .keys()
        .filter_map(|stream| {
            let reservation = &pointer.metadata_generations.get(stream)?.reservation;
            (reservation.run_id == active.run_id && reservation.next_ordinal > 0).then(|| {
                ManifestOutput {
                    stream: stream.clone(),
                    uri: String::new(),
                    generation: 0,
                    sha256: String::new(),
                    bytes: 0,
                    records: reservation.next_ordinal,
                    cursor: pointer
                        .cursor_states
                        .get(stream)
                        .filter(|_| active.repair_id.is_none())
                        .map(|state| state.value.clone()),
                }
            })
        })
        .collect()
}

/// What a destination that keeps the pointer in its own tables writes for one checkpoint, inside
/// its transaction: the pointer of the row it holds locked, advanced by
/// [`advance_external_checkpoint`] with the schema observed so far, and its bytes. `None` when
/// the unit holds no record and the cursor is already there: there is nothing to commit.
///
/// # Errors
/// [`CommitError::ConcurrentModification`] when the row is not at the generation the lease holder
/// last saw, [`CommitError::LeaseExpired`], [`CommitError::InvalidPointer`],
/// [`CommitError::PointerTooLarge`], and the errors of [`advance_external_checkpoint`].
pub fn external_checkpoint_pointer(
    row_generation: u64,
    row_bytes: &[u8],
    expected_generation: u64,
    output: &ExternalCommittedOutput,
    checkpoint: &CursorCheckpoint,
    observation: Option<crate::execution::SourceSchemaObservation>,
    now: DateTime<Utc>,
) -> Result<Option<(CommitPointer, Vec<u8>)>, CommitError> {
    if !super::pointer_bytes_ok(row_generation, row_bytes.len()) {
        return Err(CommitError::InvalidPointer);
    }
    // The pointer moves whenever another holder claims or renews the run, so a holder that lost
    // its lease still carries the old generation.
    if row_generation != expected_generation {
        return Err(CommitError::ConcurrentModification);
    }
    let mut pointer: CommitPointer =
        serde_json::from_slice(row_bytes).map_err(|_| CommitError::InvalidPointer)?;
    if pointer
        .active_run
        .as_ref()
        .is_none_or(|active| active.lease_deadline <= now)
    {
        return Err(CommitError::LeaseExpired);
    }
    if output.records == 0
        && pointer
            .cursor_states
            .get(&output.stream)
            .is_some_and(|state| state.value == checkpoint.value)
    {
        return Ok(None);
    }
    advance_external_checkpoint(&mut pointer, output, checkpoint, now)?;
    let active = pointer
        .active_run
        .as_mut()
        .ok_or(CommitError::FencedOwner)?;
    if let Some(observation) = observation {
        if !observation.is_valid()
            || !active
                .manifest_inputs
                .selected_stream_names
                .contains(&output.stream)
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        active
            .source_schema_observations
            .insert(output.stream.clone(), observation);
    }
    if !active.source_schema_observations_are_valid() {
        return Err(CommitError::InvalidPointer);
    }
    let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    Ok(Some((pointer, bytes)))
}

/// Publish outputs committed by an external table destination, their cursor
/// checkpoints, and the destination's terminal record through one pointer CAS
/// against the observed generation.
///
/// Each output replaces its stream's external view (append modes require the view's
/// output identity, or the one a matching evolution proof continues it to, and an unchanged
/// target) and drops any GCS view of the same stream. An
/// incremental checkpoint advances with its stream, and a full-refresh
/// overwrite clears the stream's cursor. History, the terminal reference, and
/// clearing the active run land in the same write. The observed pointer must
/// still hold this exact attempt, owner, and fence, and the terminal record
/// must be this attempt's record under a registered destination prefix. The
/// caller validates the outputs and the terminal record's contents beforehand.
///
/// Returns the new pointer generation, or `None` when another writer won the
/// race and the caller must re-read the pointer and decide again.
///
/// # Errors
/// Returns `FencedOwner` for another attempt, `InvalidPreparedOutput` for
/// empty or duplicate outputs or a foreign terminal record, identity and size
/// violations, and control-store read failures.
#[allow(clippy::too_many_arguments)]
pub fn compare_and_swap_external_publication<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pointer_path: &str,
    pointer: CommitPointer,
    observed_generation: u64,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    outputs: &[ExternalCommittedOutput],
    cursor_states: &BTreeMap<String, CursorCheckpoint>,
    terminal_record: &ObjectRef,
    timeout: std::time::Duration,
) -> Result<Option<u64>, CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    compare_and_swap_external_publication_with_history(
        store,
        pointer_path,
        pointer,
        observed_generation,
        run_id,
        attempt_id,
        owner,
        fence,
        outputs,
        cursor_states,
        terminal_record,
        timeout,
        &mut history,
    )
    .map_err(super::history_read::compatibility_error)
}

#[allow(clippy::too_many_arguments)]
pub fn compare_and_swap_external_publication_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pointer_path: &str,
    mut pointer: CommitPointer,
    observed_generation: u64,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    outputs: &[ExternalCommittedOutput],
    cursor_states: &BTreeMap<String, CursorCheckpoint>,
    terminal_record: &ObjectRef,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<Option<u64>, CommitError> {
    history.check()?;
    if !pointer.has_valid_schema_version() {
        return Err(CommitError::InvalidPointer);
    }
    super::object_revision::check_pointer_namespace(&pointer, store.object_namespace())?;
    if !pointer.active_run.as_ref().is_some_and(|active| {
        active.run_id == run_id
            && active.attempt_id == attempt_id
            && active.owner == owner
            && active.fence == fence
    }) {
        return Err(CommitError::FencedOwner);
    }
    let mut streams = std::collections::BTreeSet::new();
    let parts: Vec<_> = terminal_record.path.split('/').collect();
    if outputs.is_empty()
        || outputs
            .iter()
            .any(|output| !streams.insert(output.stream.as_str()))
        || parts.len() != 4
        || pointer_path != crate::commit::pointer_path(parts[1])
        || parts[2] != run_id
        || parts[3] != format!("{attempt_id}.json")
        || terminal_record_reader(&terminal_record.path).is_none()
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    for output in outputs {
        let stream = &output.stream;
        if matches!(output.mode, WriteMode::Append | WriteMode::AppendDeduped)
            && (pointer
                .external_streams
                .get(stream)
                .is_some_and(|previous| !external_view_accepts(previous, output))
                || pointer
                    .streams
                    .get(stream)
                    .is_some_and(|previous| previous.identity != output.identity))
        {
            return Err(CommitError::AppendIdentityMismatch);
        }
        pointer.external_streams.insert(
            stream.clone(),
            ExternalStreamView {
                identity: output.identity.clone(),
                target: output.target.clone(),
            },
        );
        pointer.streams.remove(stream);
        if let Some(checkpoint) = cursor_states.get(stream) {
            super::cursor_state::validate_checkpoint(checkpoint)?;
            if output.source_mode != SourceSyncMode::Incremental {
                return Err(CommitError::InvalidPreparedOutput);
            }
            let replaced =
                super::carry_previous_cursor(pointer.cursor_states.get(stream), checkpoint.clone());
            pointer.cursor_states.insert(stream.clone(), replaced);
        } else if output.source_mode == SourceSyncMode::FullRefresh
            && matches!(
                output.mode,
                WriteMode::Overwrite | WriteMode::OverwriteDeduped
            )
        {
            pointer.cursor_states.remove(stream);
        }
        pointer.history.push(CommittedRun {
            repair_id: None,
            source_schema_observation: None,
            run_id: run_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
            stream: stream.clone(),
            mode: output.mode,
            source_mode: output.source_mode,
            objects: Vec::new(),
            prepared_record: Some(terminal_record.clone()),
        });
    }
    super::mark_metadata_published(
        &mut pointer,
        run_id,
        outputs.iter().map(|output| output.stream.as_str()),
    )?;
    pointer.active_run = None;
    pointer.terminal_outcomes.push(terminal_record.clone());
    archive::archive_overflow_with_history(store, parts[1], &mut pointer, timeout, history)?;
    let pointer_bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    if pointer_bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    match history.complete(store.compare_and_swap(
        pointer_path,
        Some(observed_generation),
        pointer_bytes.clone(),
        history.timeout(timeout)?,
    )) {
        Ok(CasResult::Written { generation }) => Ok(Some(generation)),
        Ok(CasResult::Conflict) => Ok(None),
        Err(_) => {
            let latest = history
                .complete(store.read(pointer_path, history.timeout(timeout)?))?
                .ok_or_else(|| history.storage_error(CommitError::StoreFailure))?;
            Ok((latest.bytes == pointer_bytes).then_some(latest.generation))
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit/external/tests.rs"]
mod tests;
