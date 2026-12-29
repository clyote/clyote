//! The cleanup of a stream's published names that no list holds: names below a list's first number, the
//! names a cut copy may have left, and the copies of a publisher that lost its final write.
use super::{
    FlatPartsState, FlatPartsTarget, FlatStream, MAX_LISTED_OBJECTS, PublishedObjectPort,
    published_name, read_state,
};
use clyote_core::commit::{CommitControlPort, CommitError};
use std::collections::BTreeMap;
use std::time::Duration;

/// Delete the published names of a stream that lie below each folder's first number of `list`'s
/// current list, or below the folder's counter for a folder the list does not hold. A name of the
/// list, a name at or past a counter (a later publisher's) and a compacted file (named by the
/// compaction record, not by number) stay. Each deletion names the generation it listed. Returns how
/// many were deleted.
pub(super) fn retire_below_first<D: PublishedObjectPort + ?Sized>(
    data: &mut D,
    stream_prefix: &str,
    list: &FlatPartsState,
    timeout: Duration,
) -> Result<u64, CommitError> {
    let mut retired = 0;
    for listed in data.list_published(stream_prefix, MAX_LISTED_OBJECTS, timeout)? {
        if published_name(stream_prefix, &listed.path)
            .is_some_and(|name| name.number < list.superseded_below(&name.folder()))
            && data.delete_published(&listed.path, listed.generation, timeout)?
        {
            retired += 1;
        }
    }
    Ok(retired)
}

/// The union of two sets of per-folder ranges: one range per folder, from the lowest start to the
/// highest end.
pub(super) fn merge_ranges(
    a: &BTreeMap<String, (u64, u64)>,
    b: &BTreeMap<String, (u64, u64)>,
) -> BTreeMap<String, (u64, u64)> {
    let mut merged = a.clone();
    for (folder, (from, to)) in b {
        merged
            .entry(folder.clone())
            .and_modify(|range| *range = (range.0.min(*from), range.1.max(*to)))
            .or_insert((*from, *to));
    }
    merged
}

/// Delete the objects a cut copy may have left under the numbers of `owed`: one listing of the
/// stream, since a name holds its run's start and cannot be told from its number alone. Only a
/// number below the list's first of its folder is touched, so a name of the current list never is.
/// Each deletion names the generation it listed. Returns how many were deleted.
pub(super) fn sweep_at_risk<D: PublishedObjectPort + ?Sized>(
    data: &mut D,
    stream_prefix: &str,
    list: &FlatPartsState,
    owed: &BTreeMap<String, (u64, u64)>,
    timeout: Duration,
) -> Result<u64, CommitError> {
    let mut deleted = 0;
    for listed in data.list_published(stream_prefix, MAX_LISTED_OBJECTS, timeout)? {
        let at_risk = published_name(stream_prefix, &listed.path).is_some_and(|name| {
            let folder = name.folder();
            name.number < list.superseded_below(&folder)
                && owed
                    .get(&folder)
                    .is_some_and(|(from, to)| (*from..*to).contains(&name.number))
        });
        if at_risk && data.delete_published(&listed.path, listed.generation, timeout)? {
            deleted += 1;
        }
    }
    Ok(deleted)
}

/// A publisher that lost its final write to another one deletes the objects it created when the
/// winner moved to another list: those names belong to a replaced view and nothing will retire
/// them, since the winner already listed. Copies of the winner's own list stay. Best effort: a
/// failure leaves them for `clyote ops publish files --prune`.
pub(super) fn remove_if_superseded<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    stream: &FlatStream,
    ours: &FlatPartsState,
    created: &[(String, u64)],
    timeout: Duration,
) where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let Ok((winner, Some(_))) = read_state(control, target.pipeline_id, stream, timeout) else {
        return;
    };
    if winner.base == ours.base || control.confirm_place(target.pipeline_id, timeout).is_err() {
        return;
    }
    for (name, generation) in created {
        let _ = data.delete_published(name, *generation, timeout);
    }
}
