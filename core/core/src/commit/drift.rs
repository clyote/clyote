//! Schema drift in the commit protocol (experimental): the committed state a comparison reads,
//! and the record that carries an approved change to the checks that continue a view.
//!
//! The committed schema of a stream is the document its committed view's output identity names,
//! recorded under `pipelines/<pipeline>/schemas/<hash>.json`; the committed cursor is the
//! pointer's cursor state. Nothing new is stored for them. A change the policy applies beyond
//! the additive rule is carried by one immutable record beside the schema document, created
//! after the policy approved it, so that [`super::evolution_allowed`] and the destinations that
//! ask for an [`super::EvolutionProof`] continue the view.
use super::{
    CommitControlPort, CommitError, CursorIdentity, check_pointer_object, decode_pointer,
    pointer_path, read_schema_document, valid_segment,
};
use crate::mapping::OutputIdentity;
use crate::schema_drift::{
    DriftClass, StreamDefinition, classes, classify, columns_differ_only, shape_of,
};
use serde_json::Value;

/// The committed output of a stream, as the pointer holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedOutput {
    pub identity: OutputIdentity,
    /// The rows live in a table (a database destination), not in objects.
    pub external: bool,
    /// The cursor identity of the stream's committed state, when it has one.
    pub cursor: Option<CursorIdentity>,
    /// The kind of the stream's committed cursor state, when it has one.
    pub cursor_kind: Option<super::CursorStateKind>,
    /// A state reset released the stream's object view.
    pub released: bool,
    /// The view or the table holds rows.
    pub rows: bool,
}

/// The committed output of `stream`, or `None` when the pipeline committed none.
pub fn committed_output(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    stream: &str,
    timeout: std::time::Duration,
) -> Result<Option<CommittedOutput>, CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let Some(object) = store.read(&pointer_path(pipeline_id), timeout)? else {
        return Ok(None);
    };
    check_pointer_object(&object)?;
    let pointer = decode_pointer(&object.bytes)?;
    let checkpoint = pointer.cursor_states.get(stream);
    let cursor = checkpoint.map(|checkpoint| checkpoint.identity.clone());
    let cursor_kind = checkpoint.map(|checkpoint| checkpoint.kind);
    Ok(match pointer.external_streams.get(stream) {
        Some(view) => Some(CommittedOutput {
            identity: view.identity.clone(),
            external: true,
            cursor,
            cursor_kind,
            released: false,
            rows: true,
        }),
        None => pointer.streams.get(stream).map(|view| CommittedOutput {
            identity: view.identity.clone(),
            external: false,
            cursor,
            cursor_kind,
            released: view.identity_reset,
            rows: !view.segments.is_empty() || view.objects.iter().any(|object| object.records > 0),
        }),
    })
}

const MARKER: &[u8] = b"schema-drift-v1";

fn transition_path(
    pipeline_id: &str,
    previous: &OutputIdentity,
    current: &OutputIdentity,
    classes: &[DriftClass],
) -> Option<String> {
    let hex = |text: &str| text.len() == 64 && text.bytes().all(|byte| byte.is_ascii_hexdigit());
    if !valid_segment(pipeline_id) || !hex(&previous.schema) || !hex(&current.schema) {
        return None;
    }
    let names = classes
        .iter()
        .map(|class| class.name())
        .collect::<Vec<_>>()
        .join("-");
    Some(format!(
        "pipelines/{pipeline_id}/schemas/{}.json.drift-from-{}.{names}",
        current.schema, previous.schema
    ))
}

/// The classes of the change from `old` to `new` when it is a change of columns alone that no
/// breaking difference is part of, or `None`.
fn approvable(old: &Value, new: &Value) -> Option<Vec<DriftClass>> {
    if !columns_differ_only(old, new) {
        return None;
    }
    let changes = classify(&shape_of(old)?, &shape_of(new)?);
    let classes = classes(&changes);
    (!classes.is_empty() && !classes.contains(&DriftClass::Breaking)).then_some(classes)
}

/// Record that the policy approved the change from `previous` to `current`. Only the schema drift
/// check calls it, after it applied the policy; the classes recorded are the ones the two
/// recorded documents differ in. Returns whether a record now exists.
pub fn record_drift_transition(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    previous: &OutputIdentity,
    current: &OutputIdentity,
    timeout: std::time::Duration,
) -> Result<bool, CommitError> {
    let Some(old) = read_schema_document(store, pipeline_id, &previous.schema, timeout)? else {
        return Ok(false);
    };
    let Some(new) = read_schema_document(store, pipeline_id, &current.schema, timeout)? else {
        return Ok(false);
    };
    let Some(classes) = approvable(&old, &new) else {
        return Ok(false);
    };
    let Some(path) = transition_path(pipeline_id, previous, current, &classes) else {
        return Ok(false);
    };
    match store.create_immutable(&path, MARKER.to_vec(), timeout) {
        Ok(_) => Ok(true),
        Err(_) => Ok(store
            .read(&path, timeout)?
            .is_some_and(|existing| existing.bytes == MARKER)),
    }
}

/// Whether the policy approved the change from `old` to `new` (the documents of `previous` and
/// `current`): the change is of columns alone, none of it breaking, and its record exists.
pub(super) fn drift_transition_approved<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    previous: &OutputIdentity,
    current: &OutputIdentity,
    old: &Value,
    new: &Value,
    timeout: std::time::Duration,
) -> Result<bool, CommitError> {
    let Some(classes) = approvable(old, new) else {
        return Ok(false);
    };
    let Some(path) = transition_path(pipeline_id, previous, current, &classes) else {
        return Ok(false);
    };
    Ok(store
        .read(&path, timeout)?
        .is_some_and(|proof| proof.bytes == MARKER))
}

/// Where the definition of `stream` (its key and cursor) as of the last run is recorded.
fn definition_path(pipeline_id: &str, stream: &str) -> Option<String> {
    valid_segment(pipeline_id).then(|| {
        format!(
            "pipelines/{pipeline_id}/definitions/{}.json",
            crate::digest::sha256_hex(stream)
        )
    })
}

/// The recorded definition of `stream` and the generation of its record. A record that cannot be
/// read as a definition is no record.
pub fn read_stream_definition(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    stream: &str,
    timeout: std::time::Duration,
) -> Result<Option<(u64, StreamDefinition)>, CommitError> {
    let Some(path) = definition_path(pipeline_id, stream) else {
        return Err(CommitError::InvalidPipelineId);
    };
    let Some(object) = store.read(&path, timeout)? else {
        return Ok(None);
    };
    Ok(serde_json::from_slice(&object.bytes)
        .ok()
        .map(|definition| (object.generation, definition)))
}

/// Record the definition of `stream`, replacing the record of generation `replaces` (or creating
/// it when there is none). Best effort: a record that cannot be written leaves the key and cursor
/// of this stream unchecked at the next run, which is how a stream committed before the record
/// existed is treated, and a lost race is left to the run that won it.
pub fn record_stream_definition(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    stream: &str,
    replaces: Option<u64>,
    definition: &StreamDefinition,
    timeout: std::time::Duration,
) {
    let Some(path) = definition_path(pipeline_id, stream) else {
        return;
    };
    let Ok(bytes) = serde_json::to_vec(definition) else {
        return;
    };
    let _ = match replaces {
        Some(generation) => store
            .compare_and_swap(&path, Some(generation), bytes, timeout)
            .map(|_| ()),
        None => store.create_immutable(&path, bytes, timeout).map(|_| ()),
    };
}

/// Make the record of `stream` say what `definition` says of `protect`, the pending one
/// included, keeping what it holds of the key and the cursor; a stream with no record gets
/// `definition`. Unlike [`record_stream_definition`], a record that cannot be written is an
/// error: the next run compares the protection of its rows with this one.
pub fn record_stream_protection(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    stream: &str,
    definition: &StreamDefinition,
    timeout: std::time::Duration,
) -> Result<(), CommitError> {
    let Some(path) = definition_path(pipeline_id, stream) else {
        return Err(CommitError::InvalidPipelineId);
    };
    let recorded = read_stream_definition(store, pipeline_id, stream, timeout)?;
    let (generation, updated) = match recorded {
        Some((_, old))
            if old.protect == definition.protect
                && old.protect_key_check == definition.protect_key_check
                && old.pending == definition.pending =>
        {
            return Ok(());
        }
        Some((generation, old)) => (
            Some(generation),
            StreamDefinition {
                protect: definition.protect.clone(),
                protect_key_check: definition.protect_key_check.clone(),
                pending: definition.pending.clone(),
                ..old
            },
        ),
        None => (None, definition.clone()),
    };
    let bytes = serde_json::to_vec(&updated).map_err(|_| CommitError::InvalidPreparedOutput)?;
    match generation {
        Some(generation) => {
            match store.compare_and_swap(&path, Some(generation), bytes, timeout)? {
                super::CasResult::Written { .. } => Ok(()),
                super::CasResult::Conflict => Err(CommitError::ConcurrentModification),
            }
        }
        None => store.create_immutable(&path, bytes, timeout).map(|_| ()),
    }
}
