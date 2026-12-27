//! Whose a data folder is, said before anything is put in it: by a marker beside the tables, in
//! the delivery bucket (under the hidden root, `owners/<folder>/<table>.json`), which two
//! Pipelines see however far apart their control records are; and, for a store that keeps none
//! there, by one in the control store (`owners/<folder>/<table>.json`).

use super::{Area, PublishedObjectPort, published_prefix};
use clyote_core::commit::{
    CasResult, CommitControlPort, CommitError, parse_pointer_object, pointer_path,
};
use clyote_core::execution::ObjectPort;
use clyote_core::raw_names::{
    MarkerOp, RawFolderClaim, STAGE_TABLES, owner_marker_path, split_step, step_folder,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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

    /// [`MarkerOp::Read`] of each of `names`, in their order; a store that can read several at
    /// once does.
    ///
    /// # Errors
    /// A marker cannot be read.
    fn read_all(
        &mut self,
        names: &[String],
        timeout: Duration,
    ) -> Result<Vec<Option<Vec<u8>>>, CommitError> {
        names
            .iter()
            .map(|name| self.marker(name, MarkerOp::Read, timeout))
            .collect()
    }
}

/// How many markers are read at the same time.
const READERS: usize = 8;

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

    fn read_all(
        &mut self,
        names: &[String],
        timeout: Duration,
    ) -> Result<Vec<Option<Vec<u8>>>, CommitError> {
        let read = |objects: &mut dyn ObjectPort, name: &String| {
            objects
                .marker(name, MarkerOp::Read, timeout)
                .map_err(|_| CommitError::StoreFailure)
        };
        let mut handles = (1..names.len().min(READERS))
            .map_while(|_| self.0.fork_for_writer())
            .collect::<Vec<_>>();
        if handles.is_empty() {
            return names
                .iter()
                .map(|name| self.marker(name, MarkerOp::Read, timeout))
                .collect();
        }
        let share = names.len().div_ceil(handles.len());
        std::thread::scope(|scope| {
            let readers = handles
                .iter_mut()
                .zip(names.chunks(share))
                .map(|(objects, names)| {
                    scope.spawn(move || {
                        names
                            .iter()
                            .map(|name| read(&mut **objects, name))
                            .collect::<Result<Vec<_>, _>>()
                    })
                })
                .collect::<Vec<_>>();
            let mut found = Vec::with_capacity(names.len());
            for reader in readers {
                found.extend(reader.join().map_err(|_| CommitError::StoreFailure)??);
            }
            Ok(found)
        })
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

/// The name of the marker beside the tables for the table `dir` of the folder `folder`. It is
/// named after the folder the table has in the bucket, however that was chosen, and it is
/// lower case, so that two folders which are one on macOS and Windows meet in one marker.
#[must_use]
pub fn delivery_marker(prefix: &str, folder: &str, dir: &str) -> String {
    let table = published_prefix("", Area::Data, folder, dir).to_ascii_lowercase();
    let root = clyote_core::commit::hidden_area::hidden_root(prefix);
    format!("{root}/owners/{}.json", table.trim_end_matches('/'))
}

/// Who claims.
#[derive(Clone, Copy, Debug)]
pub struct Claimant<'a> {
    pub pipeline_id: &'a str,
    pub prefix: &'a str,
    /// Where the control records of the Pipeline are, as the marker beside the tables keeps it.
    /// Empty when that is not known: its claim is then never taken over.
    pub control_place: &'a str,
    /// The generation of the Pipeline's commit pointer as this run found it, zero with none. A
    /// later one says that a run of the Pipeline has come and gone since.
    pub seen: u64,
    /// The Pipeline has published these tables before: two of its streams that differ only in
    /// letter case keep the folders they have.
    pub keeps_case: bool,
}

/// How long after it was written a marker is taken to belong to a run that is about to start:
/// the claim comes before the run holds its Pipeline.
const STARTING: Duration = Duration::from_secs(15 * 60);

/// The time as a marker records it.
#[must_use]
pub fn marked_at() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// Whether the Pipeline of `marker` has committed nothing and is not running, by the records in
/// the place `control` reads, and the run that wrote the marker is over: a run of that Pipeline
/// has come and gone since, or the marker is old. `false` when that cannot be read.
pub fn owns_nothing<C: CommitControlPort + ?Sized>(
    control: &mut C,
    marker: &Value,
    timeout: Duration,
) -> bool {
    let number = |key: &str| marker.get(key).and_then(Value::as_u64).unwrap_or(0);
    let old = marked_at().saturating_sub(number("at")) > STARTING.as_secs();
    match control.read(&pointer_path(text(marker, "pipeline_id")), timeout) {
        Ok(None) => old,
        Ok(Some(stored)) => {
            let idle = parse_pointer_object(&stored).is_ok_and(|pointer| {
                pointer.history.is_empty()
                    && pointer.streams.is_empty()
                    && pointer.active_run.is_none()
            });
            idle && (old || stored.generation != number("seen"))
        }
        Err(_) => false,
    }
}

/// Whether the owner of a marker has left the folder: asked of the records of this place.
pub type Gone<'a, C> = dyn FnMut(&mut C, &Value) -> bool + 'a;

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
    gone: &mut Gone<'_, C>,
) -> Result<Held, RawFolderClaim> {
    let owner = owner_of(marker)?;
    let other = text(&owner, "pipeline_id");
    if claimant.keeps_case
        && other == claimant.pipeline_id
        && text(&owner, "table").eq_ignore_ascii_case(table)
    {
        return Ok(Held::Mine);
    }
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
    if same_place && gone(control, &owner) {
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

/// Refuse the marker of a table of another Pipeline found above or below `folder`.
fn around<C: CommitControlPort + ?Sized>(
    control: &mut C,
    claimant: Claimant<'_>,
    owner: &Value,
    folder: &str,
    other: &str,
    gone: &mut Gone<'_, C>,
) -> Result<(), RawFolderClaim> {
    let pipeline = text(owner, "pipeline_id");
    // The folder of a stage holds its own tables, of whatever Pipeline writes them.
    if text(owner, "stream") == STAGE_TABLES || pipeline == claimant.pipeline_id {
        return Ok(());
    }
    let same_place =
        !claimant.control_place.is_empty() && text(owner, "control") == claimant.control_place;
    if same_place && gone(control, owner) {
        return Ok(());
    }
    Err(RawFolderClaim::Nested {
        folder: folder.to_owned(),
        other: owner
            .get("table")
            .and_then(Value::as_str)
            .unwrap_or(other)
            .to_owned(),
        owner_pipeline: pipeline.to_owned(),
        owner_stream: text(owner, "stream").to_owned(),
    })
}

/// No folder of one table holds the folder of another: refuse when a folder above the tables of
/// `folder` is the table of another Pipeline. One read for each folder above.
fn free_above<C: CommitControlPort + ?Sized>(
    control: &mut C,
    markers: &mut dyn MarkerPort,
    claimant: Claimant<'_>,
    folder: &str,
    gone: &mut Gone<'_, C>,
    timeout: Duration,
) -> Result<(), RawFolderClaim> {
    let below = published_prefix("", Area::Data, folder, "");
    let segments = below
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>();
    let root = clyote_core::commit::hidden_area::hidden_root(claimant.prefix);
    let above = (1..=segments.len())
        .map(|length| segments[..length].join("/"))
        .collect::<Vec<_>>();
    for table in &above {
        let name = format!("{root}/owners/{}.json", table.to_ascii_lowercase());
        // These lie outside the folders an identity limited to its own may read: what cannot
        // be read refuses nobody.
        if let Ok(Some(marker)) = markers.marker(&name, MarkerOp::Read, timeout) {
            around(control, claimant, &owner_of(&marker)?, folder, table, gone)?;
        }
    }
    Ok(())
}

/// The names a marker of the same table has when its folder was chosen the other way: a `path`
/// that spells out a prefix has its marker at the root of the bucket, and a prefix keeps its own
/// below it.
fn other_roots(prefix: &str, folder: &str, dir: &str) -> Vec<String> {
    let table = published_prefix(prefix, Area::Data, folder, dir).to_ascii_lowercase();
    let table = table.trim_end_matches('/');
    let hidden = clyote_core::commit::hidden_area::hidden_root("");
    if !prefix.trim_matches('/').is_empty() {
        return vec![format!("{hidden}/owners/{table}.json")];
    }
    table
        .match_indices("/data/")
        .map(|(at, _)| {
            let root = clyote_core::commit::hidden_area::hidden_root(&table[..at]);
            format!("{root}/owners/{}.json", &table[at + 1..])
        })
        .collect()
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
    gone: &mut Gone<'_, C>,
    timeout: Duration,
) -> Result<(), RawFolderClaim> {
    let unavailable = |_| RawFolderClaim::Unavailable;
    // `data/<step>/<name>/` may be the table `<name>` of a Pipeline called as the step, published
    // before steps had folders: nothing is put inside another's table.
    if let Some((step, rest)) = split_step(folder) {
        // The folder of a stage lies deeper: the table it would be in is its first segment.
        let name = rest.split_once('/').map_or(rest, |(name, _)| name);
        // Outside the folders an identity limited to its own may read, like the ones above.
        if let Ok(Some(stored)) = control.read(&owner_marker_path(step, name), timeout) {
            let owner = owner_of(&stored.bytes)?;
            return Err(RawFolderClaim::Owned {
                folder: folder.to_owned(),
                owner_pipeline: text(&owner, "pipeline_id").to_owned(),
                owner_stream: text(&owner, "stream").to_owned(),
            });
        }
    }
    free_above(control, markers, claimant, folder, gone, timeout)?;
    let mut recorded = Vec::with_capacity(names.len());
    for (stream, dir) in names {
        let path = owner_marker_path(folder, dir);
        let stored = control.read(&path, timeout).map_err(unavailable)?;
        let mut mine = false;
        if let Some(stored) = &stored {
            let owner = owner_of(&stored.bytes)?;
            mine = owner == json!({"pipeline_id": claimant.pipeline_id, "stream": stream});
            let other = text(&owner, "pipeline_id");
            if !mine && (other == claimant.pipeline_id || !gone(control, &owner)) {
                return Err(RawFolderClaim::Owned {
                    folder: format!("{folder}/{dir}"),
                    owner_pipeline: other.to_owned(),
                    owner_stream: text(&owner, "stream").to_owned(),
                });
            }
        }
        recorded.push((path, stored.map(|stored| stored.generation), mine));
    }
    let marker_names = names
        .values()
        .map(|dir| delivery_marker(claimant.prefix, folder, dir))
        .collect::<Vec<_>>();
    let there = markers
        .read_all(&marker_names, timeout)
        .map_err(unavailable)?;
    let mut beside = Vec::with_capacity(names.len());
    for (((stream, dir), name), there) in names.iter().zip(marker_names).zip(there) {
        let table = format!("{folder}/{dir}");
        let found = match &there {
            Some(there) => Some((
                held(control, claimant, there, stream, &table, gone)?,
                there.clone(),
            )),
            None => None,
        };
        // A table that is new here may not hold the tables of another. The folder of a stage
        // holds the tables of the stage.
        if found.is_none() && stream != STAGE_TABLES {
            let inside = format!("{}/", name.trim_end_matches(".json"));
            if let Some(below) = markers
                .marker(&inside, MarkerOp::Below, timeout)
                .map_err(unavailable)?
            {
                for owner in owner_of(&below)?.as_array().into_iter().flatten() {
                    around(control, claimant, owner, &table, "a table below it", gone)?;
                }
            }
        }
        if found.is_none() {
            for elsewhere in other_roots(claimant.prefix, folder, dir) {
                // Read only, and passed over where the identity may not read there.
                let Ok(Some(marker)) = markers.marker(&elsewhere, MarkerOp::Read, timeout) else {
                    continue;
                };
                let owner = owner_of(&marker)?;
                if text(&owner, "pipeline_id") != claimant.pipeline_id {
                    return Err(RawFolderClaim::Owned {
                        folder: table,
                        owner_pipeline: text(&owner, "pipeline_id").to_owned(),
                        owner_stream: text(&owner, "stream").to_owned(),
                    });
                }
            }
        }
        beside.push((name, table, found));
    }
    let mut kept = false;
    for ((stream, _), (name, table, found)) in names.iter().zip(beside) {
        // A marker of a Pipeline that has published stays as it is; a claim made before the
        // source is read, by one that has not, writes it again so that it speaks of this run.
        let stays = claimant.keeps_case || claimant.control_place.is_empty();
        if matches!(found, Some((Held::Mine, _))) && stays {
            kept = true;
            continue;
        }
        let marker = serde_json::to_vec(&json!({
            "pipeline_id": claimant.pipeline_id,
            "stream": stream,
            "table": table,
            "control": claimant.control_place,
            "at": marked_at(),
            "seen": claimant.seen,
        }))
        .map_err(|_| RawFolderClaim::Unavailable)?;
        let mut was = found.map(|(_, was)| was);
        let mut lost = 0;
        loop {
            let op = match &was {
                Some(was) => MarkerOp::Replace {
                    was,
                    bytes: &marker,
                },
                None => MarkerOp::Create(&marker),
            };
            let Some(there) = markers.marker(&name, op, timeout).map_err(unavailable)? else {
                break;
            };
            kept = true;
            if there == marker {
                break;
            }
            // Another run wrote first: what it wrote is read once more, and its owner is not
            // overwritten while it is there.
            match held(control, claimant, &there, stream, &table, gone)? {
                Held::Mine => break,
                Held::Left if lost == 0 => {
                    lost += 1;
                    was = Some(there);
                }
                Held::Left => {
                    let owner = owner_of(&there)?;
                    return Err(RawFolderClaim::Owned {
                        folder: table,
                        owner_pipeline: text(&owner, "pipeline_id").to_owned(),
                        owner_stream: text(&owner, "stream").to_owned(),
                    });
                }
            }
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
