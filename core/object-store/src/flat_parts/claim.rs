//! Whose a data folder is, said before anything is put in it: by a marker beside the tables, in
//! the delivery bucket (under the hidden root, `owners/<folder>/<table>.json`), which two
//! Pipelines see however far apart their control records are; and, for a store that keeps none
//! there, by one in the control store (`owners/<folder>/<table>.json`).

use super::PublishedObjectPort;
use clyote_core::commit::{
    CasResult, CommitControlPort, CommitError, parse_pointer_object, pointer_path,
};
use clyote_core::execution::ObjectPort;
use clyote_core::raw_names::{
    MarkerOp, RawFolderClaim, owner_marker_path, split_step, step_folder,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

/// The markers beside the tables.
pub trait MarkerPort {
    /// Do `op` on the marker `name` and give what is there afterwards. `None` when nothing is
    /// there, and for a store that keeps no such marker.
    ///
    /// # Errors
    /// The marker cannot be written or read.
    fn marker(
        &mut self,
        name: &str,
        op: MarkerOp<'_>,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError>;
}

/// No markers beside the tables: a destination whose folders say it themselves.
pub struct NoMarkers;

impl MarkerPort for NoMarkers {
    fn marker(
        &mut self,
        _name: &str,
        _op: MarkerOp<'_>,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        Ok(None)
    }
}

/// The markers through the store a run stages in.
pub struct Staged<'a, O: ?Sized>(pub &'a mut O);

impl<O: ObjectPort + ?Sized> MarkerPort for Staged<'_, O> {
    fn marker(
        &mut self,
        name: &str,
        op: MarkerOp<'_>,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        self.0
            .marker(name, op, timeout)
            .map_err(|_| CommitError::StoreFailure)
    }
}

/// The markers through the store the tables are published with.
pub struct Published<'a, D: ?Sized>(pub &'a mut D);

impl<D: PublishedObjectPort + ?Sized> MarkerPort for Published<'_, D> {
    fn marker(
        &mut self,
        name: &str,
        op: MarkerOp<'_>,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        self.0.marker(name, op, timeout)
    }
}

/// The most bytes of one marker.
const MARKER_BYTES: usize = 4096;

/// [`PublishedObjectPort::marker`] over the other calls of the port.
pub(super) fn create_or_read<D: PublishedObjectPort + ?Sized>(
    data: &mut D,
    name: &str,
    op: MarkerOp<'_>,
    timeout: Duration,
) -> Result<Option<Vec<u8>>, CommitError> {
    let there = |data: &mut D| -> Result<Option<u64>, CommitError> {
        Ok(data
            .list_published(name, 2, timeout)?
            .into_iter()
            .find(|object| object.path == name)
            .map(|object| object.generation))
    };
    let read = |data: &mut D| -> Result<Option<Vec<u8>>, CommitError> {
        match there(data)? {
            Some(generation) => data.read_published(name, generation, MARKER_BYTES, timeout),
            None => Ok(None),
        }
    };
    let bytes = match op {
        MarkerOp::Read => return read(data),
        MarkerOp::Create(bytes) => bytes,
        MarkerOp::Replace(bytes) => {
            if let Some(generation) = there(data)? {
                data.delete_published(name, generation, timeout)?;
            }
            bytes
        }
    };
    let Err(error) = data.put_create_only(name, bytes.to_vec(), timeout) else {
        return Ok(Some(bytes.to_vec()));
    };
    read(data)?.map(Some).ok_or(error)
}

/// The name of the marker beside the tables for the table `dir` of the folder `folder`. It is
/// lower case, so that two folders which are one on macOS and Windows meet in one marker.
#[must_use]
pub fn delivery_marker(prefix: &str, folder: &str, dir: &str) -> String {
    let folder = folder
        .split('/')
        .filter(|segment| !segment.is_empty())
        .map(clyote_core::raw_names::folder_name)
        .collect::<Vec<_>>()
        .join("/");
    let name =
        format!("{folder}/{}.json", clyote_core::raw_names::folder_name(dir)).to_ascii_lowercase();
    let root = clyote_core::commit::hidden_area::hidden_root(prefix);
    format!("{root}/owners/{name}")
}

/// Who claims.
#[derive(Clone, Copy, Debug)]
pub struct Claimant<'a> {
    pub pipeline_id: &'a str,
    pub prefix: &'a str,
    /// Where the control records of the Pipeline are, as the marker beside the tables keeps it.
    /// Empty when that is not known: its claim is then never taken over.
    pub control_place: &'a str,
}

/// Whether the Pipeline `owner` has committed nothing and is not running, by the records in the
/// place `control` reads. `false` when that cannot be read.
pub fn owns_nothing<C: CommitControlPort + ?Sized>(
    control: &mut C,
    owner: &str,
    timeout: Duration,
) -> bool {
    match control.read(&pointer_path(owner), timeout) {
        Ok(None) => true,
        Ok(Some(stored)) => parse_pointer_object(&stored).is_ok_and(|pointer| {
            pointer.history.is_empty() && pointer.streams.is_empty() && pointer.active_run.is_none()
        }),
        Err(_) => false,
    }
}

fn owner_of(marker: &[u8]) -> Result<Value, RawFolderClaim> {
    serde_json::from_slice(marker).map_err(|_| RawFolderClaim::Unavailable)
}

fn text<'a>(owner: &'a Value, key: &str) -> &'a str {
    owner.get(key).and_then(Value::as_str).unwrap_or("?")
}

/// What one marker beside the tables means for a claim of `table` by `stream`.
enum Held {
    Mine,
    /// Its owner has nothing and keeps its records where this Pipeline does.
    Left,
}

fn held<C: CommitControlPort + ?Sized>(
    control: &mut C,
    claimant: Claimant<'_>,
    marker: &[u8],
    stream: &str,
    table: &str,
    gone: &mut dyn FnMut(&mut C, &str) -> bool,
) -> Result<Held, RawFolderClaim> {
    let owner = owner_of(marker)?;
    let other = text(&owner, "pipeline_id");
    if other == claimant.pipeline_id && text(&owner, "stream") == stream {
        // The marker of a stage, and one written by hand, may name no table.
        let there = text(&owner, "table");
        if there != table && there.eq_ignore_ascii_case(table) {
            return Err(RawFolderClaim::LetterCase {
                folder: table.to_owned(),
                existing: there.to_owned(),
            });
        }
        return Ok(Held::Mine);
    }
    let same_place =
        !claimant.control_place.is_empty() && text(&owner, "control") == claimant.control_place;
    if same_place && gone(control, other) {
        return Ok(Held::Left);
    }
    let there = text(&owner, "table");
    if there != table && there.eq_ignore_ascii_case(table) {
        return Err(RawFolderClaim::LetterCase {
            folder: table.to_owned(),
            existing: there.to_owned(),
        });
    }
    Err(RawFolderClaim::Owned {
        folder: table.to_owned(),
        owner_pipeline: other.to_owned(),
        owner_stream: text(&owner, "stream").to_owned(),
    })
}

/// Claim the folder `folder` for every `(stream key, table)` of `names`. Nothing is written
/// unless all of them are free.
///
/// The marker beside the tables decides, where the store keeps one: it is seen by every
/// Pipeline that delivers there, and by no other. A marker in the control store is honoured, and
/// written only for a store that keeps none beside the tables. One whose owner `gone` says has
/// nothing is taken over, when the owner is known to keep its records where `gone` reads.
///
/// # Errors
/// A folder belongs to another, or a marker cannot be read or written.
pub fn claim_folder<C: CommitControlPort + ?Sized>(
    control: &mut C,
    markers: &mut dyn MarkerPort,
    claimant: Claimant<'_>,
    folder: &str,
    names: &BTreeMap<String, String>,
    gone: &mut dyn FnMut(&mut C, &str) -> bool,
    timeout: Duration,
) -> Result<(), RawFolderClaim> {
    let unavailable = |_| RawFolderClaim::Unavailable;
    // `data/<step>/<name>/` may be the table `<name>` of a Pipeline called as the step, published
    // before steps had folders: nothing is put inside another's table.
    if let Some((step, name)) = split_step(folder) {
        let held_by = |marker: &[u8]| {
            owner_of(marker).map(|owner| RawFolderClaim::Owned {
                folder: folder.to_owned(),
                owner_pipeline: text(&owner, "pipeline_id").to_owned(),
                owner_stream: text(&owner, "stream").to_owned(),
            })
        };
        let in_control = control
            .read(&owner_marker_path(step, name), timeout)
            .map_err(unavailable)?;
        if let Some(stored) = in_control {
            return Err(held_by(&stored.bytes)?);
        }
        let beside = delivery_marker(claimant.prefix, step, name);
        if let Some(there) = markers
            .marker(&beside, MarkerOp::Read, timeout)
            .map_err(unavailable)?
        {
            return Err(held_by(&there)?);
        }
    }
    let mut recorded = Vec::with_capacity(names.len());
    for (stream, dir) in names {
        let path = owner_marker_path(folder, dir);
        let stored = control.read(&path, timeout).map_err(unavailable)?;
        let mut mine = false;
        if let Some(stored) = &stored {
            let owner = owner_of(&stored.bytes)?;
            mine = owner == json!({"pipeline_id": claimant.pipeline_id, "stream": stream});
            let other = text(&owner, "pipeline_id");
            if !mine && (other == claimant.pipeline_id || !gone(control, other)) {
                return Err(RawFolderClaim::Owned {
                    folder: format!("{folder}/{dir}"),
                    owner_pipeline: other.to_owned(),
                    owner_stream: text(&owner, "stream").to_owned(),
                });
            }
        }
        recorded.push((path, stored.map(|stored| stored.generation), mine));
    }
    let mut beside = Vec::with_capacity(names.len());
    for (stream, dir) in names {
        let name = delivery_marker(claimant.prefix, folder, dir);
        let table = format!("{folder}/{dir}");
        let there = markers
            .marker(&name, MarkerOp::Read, timeout)
            .map_err(unavailable)?;
        let found = match &there {
            Some(there) => Some(held(control, claimant, there, stream, &table, gone)?),
            None => None,
        };
        beside.push((name, table, found));
    }
    let mut kept = false;
    for ((stream, _), (name, table, found)) in names.iter().zip(beside) {
        if matches!(found, Some(Held::Mine)) {
            kept = true;
            continue;
        }
        let marker = serde_json::to_vec(&json!({
            "pipeline_id": claimant.pipeline_id,
            "stream": stream,
            "table": table,
            "control": claimant.control_place,
        }))
        .map_err(|_| RawFolderClaim::Unavailable)?;
        let op = if found.is_some() {
            MarkerOp::Replace(&marker)
        } else {
            MarkerOp::Create(&marker)
        };
        if let Some(there) = markers.marker(&name, op, timeout).map_err(unavailable)? {
            // Another run may have written first.
            held(control, claimant, &there, stream, &table, gone)?;
            kept = true;
        }
    }
    if kept {
        return Ok(());
    }
    for ((stream, dir), (path, generation, mine)) in names.iter().zip(recorded) {
        if mine {
            continue;
        }
        let marker =
            serde_json::to_vec(&json!({"pipeline_id": claimant.pipeline_id, "stream": stream}))
                .map_err(|_| RawFolderClaim::Unavailable)?;
        match control.compare_and_swap(&path, generation, marker.clone(), timeout) {
            Ok(CasResult::Written { .. }) => {}
            // Another run wrote it first: it is ours only when it says so.
            Ok(CasResult::Conflict) => {
                let stored = control
                    .read(&path, timeout)
                    .map_err(unavailable)?
                    .ok_or(RawFolderClaim::Unavailable)?;
                if stored.bytes != marker {
                    let owner = owner_of(&stored.bytes)?;
                    return Err(RawFolderClaim::Owned {
                        folder: format!("{folder}/{dir}"),
                        owner_pipeline: text(&owner, "pipeline_id").to_owned(),
                        owner_stream: text(&owner, "stream").to_owned(),
                    });
                }
            }
            Err(_) => return Err(RawFolderClaim::Unavailable),
        }
    }
    Ok(())
}

/// The folders a table with no record may take when the Pipeline may not be refused, in order:
/// `folder` first, then the Pipeline's own, then one that names both, all of the same step.
#[must_use]
pub fn candidates(folder: &str, pipeline_id: &str) -> Vec<String> {
    let mut found = vec![folder.to_owned()];
    // A `path` or a `raw_path` was chosen by hand: it is that folder or none.
    let Some((step, name)) = split_step(folder) else {
        return found;
    };
    for next in [pipeline_id.to_owned(), format!("{name}_{pipeline_id}")] {
        let next = step_folder(step, &next);
        if !found.contains(&next) {
            found.push(next);
        }
    }
    found
}
