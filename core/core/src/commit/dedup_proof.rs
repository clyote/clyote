//! Whether a view holds one row for each key, read from the commit record of its last commit.
use super::{CommitControlPort, CommitError, ObjectRef, PreparedCommitRecord, WriteMode};
use std::time::Duration;

/// Whether the commit that added the last object of `objects` left `stream` with one row for
/// each key of `rule` ([`crate::dedup::key_rule_digest`]). New objects always go to the end of a
/// view, so none was added after that commit, and removing objects cannot repeat a key. A record
/// that is missing, of another attempt, or without that rule proves nothing. A view with no
/// object has no row to repeat.
///
/// # Errors
/// The store's error when the record cannot be read.
pub fn view_deduplicated_by<S>(
    store: &mut S,
    pipeline_id: &str,
    stream: &str,
    objects: &[ObjectRef],
    rule: &str,
    timeout: Duration,
) -> Result<bool, CommitError>
where
    S: CommitControlPort + ?Sized,
{
    let Some(last) = objects.last() else {
        return Ok(true);
    };
    let Some((run_id, attempt_id)) = staged_by(&last.path, pipeline_id) else {
        return Ok(false);
    };
    let path = format!("commits/{pipeline_id}/{run_id}/{attempt_id}.json");
    let Some(stored) = store.read(&path, timeout)? else {
        return Ok(false);
    };
    let Ok(record) = serde_json::from_slice::<PreparedCommitRecord>(&stored.bytes) else {
        return Ok(false);
    };
    Ok(record.pipeline_id == pipeline_id
        && record.run_id == run_id
        && record.attempt_id == attempt_id
        && record.streams.iter().any(|entry| {
            entry.stream == stream
                && entry.mode == WriteMode::AppendDeduped
                && !entry.dedup_delta
                && entry.deduplicated_by.as_deref() == Some(rule)
                // The very object the record staged: a migration or a repair writes another.
                && entry.objects.contains(last)
        }))
}

/// The run and attempt that staged an object, from `[..]staging/<pipeline>/<run>/<attempt>/..`.
fn staged_by<'a>(path: &'a str, pipeline_id: &str) -> Option<(&'a str, &'a str)> {
    path.split('/')
        .collect::<Vec<_>>()
        .windows(4)
        .rev()
        .find(|window| window[0] == "staging" && window[1] == pipeline_id)
        .map(|window| (window[2], window[3]))
}

#[cfg(test)]
#[path = "../../tests/unit/commit/dedup_proof/tests.rs"]
mod tests;
