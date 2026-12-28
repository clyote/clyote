//! Where the tables of a Pipeline lie: what their records say, and the folder a new one takes.
use super::*;

/// Whether a publication has placed `stream`: its record is there.
pub fn has_record<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    stream: &FlatStream,
    timeout: Duration,
) -> bool {
    matches!(
        read_state(control, pipeline_id, stream, timeout),
        Ok((_, Some(_)))
    )
}

/// What the claim of a Pipeline's table folders decided, so it is decided once: the publication
/// and the collection of landed files read it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FolderRecord {
    /// The folder the Pipeline asked for.
    pub asked: String,
    /// The folder it has.
    pub folder: String,
    /// The tables claimed there.
    pub tables: std::collections::BTreeSet<String>,
    /// The Pipeline had landed files before its tables had a folder of their own: they stay
    /// where they are.
    #[serde(default)]
    pub files_stay: bool,
}

fn folder_record_path(pipeline_id: &str) -> String {
    format!("pipelines/{pipeline_id}/flat-parts-folder.json")
}

/// The folder record of a Pipeline and its generation; `None` when none can be read.
pub fn read_folder<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    timeout: Duration,
) -> Option<(FolderRecord, u64)> {
    let stored = control
        .read(&folder_record_path(pipeline_id), timeout)
        .ok()??;
    let record = serde_json::from_slice(&stored.bytes).ok()?;
    Some((record, stored.generation))
}

/// Keep `record` over the generation `expected`. A record that cannot be written is decided
/// again by the next run, against the same markers.
pub fn write_folder<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    record: &FolderRecord,
    expected: Option<u64>,
    timeout: Duration,
) {
    if let Ok(bytes) = serde_json::to_vec(record) {
        let _ =
            control.compare_and_swap(&folder_record_path(pipeline_id), expected, bytes, timeout);
    }
}

/// Where the landed files of a Pipeline lie, for what collects them: beside the tables that are
/// in a folder of a step or of a `path`, else `before`.
pub fn files_folder<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    names: &BTreeMap<String, String>,
    before: &str,
    timeout: Duration,
) -> String {
    let home = match read_folder(control, pipeline_id, timeout) {
        Some((record, _)) if record.files_stay => None,
        Some((record, _)) => Some(record.folder),
        None => {
            let streams = names
                .iter()
                .map(|(key, dir)| FlatStream {
                    key: key.clone(),
                    dir: dir.clone(),
                    empty_part: None,
                    home: None,
                })
                .collect::<Vec<_>>();
            published_home(control, pipeline_id, &streams, timeout)
        }
    };
    home.filter(|home| home.starts_with('/') || clyote_core::raw_names::split_step(home).is_some())
        .unwrap_or_else(|| before.to_owned())
}

/// The folder each table that has a publication record is in, by the table's folder name;
/// `None` for the Pipeline's own, where the releases before 0.1.4 put it.
pub fn published_folders<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    streams: &[FlatStream],
    timeout: Duration,
) -> BTreeMap<String, Option<String>> {
    streams
        .iter()
        .filter_map(
            |stream| match read_state(control, pipeline_id, stream, timeout) {
                Ok((state, Some(_))) => Some((stream.dir.clone(), state.home)),
                _ => None,
            },
        )
        .collect()
}

/// Where the table of `stream` lies below the destination's bucket or directory, by its record:
/// `[<prefix>/]data/<folder>/<table>/`. `None` when no publication placed it.
pub fn published_table<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    stream: &FlatStream,
    prefix: &str,
    raw_path: &str,
    timeout: Duration,
) -> Option<String> {
    match read_state(control, pipeline_id, stream, timeout) {
        Ok((state, Some(_))) => Some(state.folder(prefix, raw_path, &stream.dir)),
        _ => None,
    }
}

/// The folder of its own that the record of one of `streams` names.
pub fn published_home<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    streams: &[FlatStream],
    timeout: Duration,
) -> Option<String> {
    streams.iter().find_map(|stream| {
        read_state(control, pipeline_id, stream, timeout)
            .ok()?
            .0
            .home
    })
}

/// Whether a stream was published before tables had a folder of their own: its record names no
/// home, so the pipeline's tables stay where they are.
pub fn published_without_home<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    streams: &[FlatStream],
    timeout: Duration,
) -> bool {
    streams.iter().any(|stream| {
        matches!(
            read_state(control, pipeline_id, stream, timeout),
            Ok((state, Some(_))) if state.home.is_none()
        )
    })
}

/// The folder of each stream of `target`: the one its record names, and for a stream that has no
/// record yet the first of [`claim::candidates`] for `folder` that is free and claimed (`local`
/// claims the folder of this machine). A pipeline already published under its own id, or under
/// `raw/`, stays where it is. A stream whose claim cannot be had keeps `folder`, where the
/// publication refuses it and records nothing.
///
/// # Errors
/// What reading the control store or listing `raw/` gives.
pub fn place_in_data_folder<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    folder: &str,
    local: &mut stage_table::ClaimFolder<'_>,
    timeout: Duration,
) -> Result<Vec<FlatStream>, CommitError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let mut streams = target.streams.to_vec();
    let mut new = Vec::new();
    for (position, stream) in target.streams.iter().enumerate() {
        if stream.home.is_some() {
            continue;
        }
        let (state, recorded) = read_state(control, target.pipeline_id, stream, timeout)?;
        if recorded.is_some() {
            streams[position].home = state.home;
        } else {
            new.push(position);
        }
    }
    if new.is_empty()
        // A Pipeline called as a step keeps the tables it has, and puts no new one among the
        // folders of the step.
        || (published_without_home(control, target.pipeline_id, target.streams, timeout)
            && target.raw_path != clyote_core::raw_names::STREAMS_STEP)
        || unrecorded_area(control, data, target, timeout)? != Area::Data
    {
        return Ok(streams);
    }
    // What was claimed before the source was read is not chosen again.
    if let Some((record, _)) = read_folder(control, target.pipeline_id, timeout) {
        new.retain(|&position| {
            let claimed = record.tables.contains(&target.streams[position].dir);
            if claimed {
                streams[position].home =
                    (record.folder != target.raw_path).then(|| record.folder.clone());
            }
            !claimed
        });
    }
    let claimant = claim::Claimant {
        pipeline_id: target.pipeline_id,
        prefix: target.prefix,
        control_place: "",
        seen: 0,
        keeps_case: false,
    };
    for position in new {
        let stream = &target.streams[position];
        let names = BTreeMap::from([(stream.key.clone(), stream.dir.clone())]);
        let mut chosen = folder.to_owned();
        for candidate in claim::candidates(folder, target.pipeline_id) {
            let claimed = local(target.pipeline_id, &candidate, &names).and_then(|()| {
                claim::claim_folder(
                    control,
                    &mut claim::Published(&mut *data),
                    claimant,
                    &candidate,
                    &names,
                    &mut |_, _| false,
                    timeout,
                )
            });
            match claimed {
                Ok(()) => {
                    chosen = candidate;
                    break;
                }
                Err(RawFolderClaim::Unavailable) => {
                    chosen = candidate;
                    break;
                }
                Err(_) => {}
            }
        }
        streams[position].home = (chosen != target.raw_path).then_some(chosen);
    }
    Ok(streams)
}

/// Where a stream with no record publishes: under `raw/` when the pipeline was published there, by
/// the records of its streams or by what lies under `raw/<raw_path>/` beside its landed files, and
/// under `data/` otherwise.
pub(super) fn unrecorded_area<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    timeout: Duration,
) -> Result<Area, CommitError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let mut recorded = None;
    for stream in target.streams {
        if let Ok((state, Some(_))) = read_state(control, target.pipeline_id, stream, timeout) {
            if state.area == Area::Raw {
                return Ok(Area::Raw);
            }
            recorded = Some(Area::Data);
        }
    }
    if let Some(area) = recorded {
        return Ok(area);
    }
    let raw = raw_stream_prefix(target.prefix, target.raw_path, "");
    let files = format!("{raw}{}/", clyote_core::execution::FILES_DIRECTORY);
    match data.list_published(&raw, MAX_LISTED_OBJECTS, timeout) {
        Ok(listed) if listed.iter().all(|object| object.path.starts_with(&files)) => Ok(Area::Data),
        // More than a listing holds is more than nothing: the pipeline stays where it was.
        Ok(_) | Err(CommitError::StagingLimitExceeded) => Ok(Area::Raw),
        Err(error) => Err(error),
    }
}

/// Whether `folder` holds a file this layout names: a part, or the compacted file of a day. Other
/// files do not count. A listing over its limit counts as holding one.
pub(super) fn holds_published_files<D: PublishedObjectPort + ?Sized>(
    data: &mut D,
    folder: &str,
    timeout: Duration,
) -> Result<bool, CommitError> {
    match data.list_published(folder, MAX_LISTED_OBJECTS, timeout) {
        Ok(listed) => Ok(listed.iter().any(|object| {
            published_name(folder, &object.path).is_some()
                || compaction::is_compacted_name(folder, &object.path)
        })),
        Err(CommitError::StagingLimitExceeded) => Ok(true),
        Err(error) => Err(error),
    }
}

/// Whether a run that committed nothing still has a publication to finish: a stream whose record
/// is missing, incomplete, from another run than `newest_committed_run`, or of a view that was
/// rewritten since without a run (`ops repartition`). An unreadable record counts as pending, so
/// the publication reports it.
pub fn flat_parts_pending<C: CommitControlPort + ?Sized>(
    control: &mut C,
    target: FlatPartsTarget<'_>,
    newest_committed_run: Option<&str>,
    timeout: Duration,
) -> bool {
    let pointer = control
        .read(&pointer_path(target.pipeline_id), timeout)
        .ok()
        .flatten()
        .and_then(|stored| parse_pointer_object(&stored).ok());
    target.streams.iter().any(|stream| {
        match read_state(control, target.pipeline_id, stream, timeout) {
            Ok((state, Some(_))) => {
                !state.complete()
                    || state.run_id.as_deref() != newest_committed_run
                    || pointer.as_ref().is_some_and(|pointer| {
                        rewritten(
                            control,
                            pointer,
                            &state,
                            target.pipeline_id,
                            stream,
                            timeout,
                        )
                    })
            }
            Ok((_, None)) => newest_committed_run.is_some(),
            Err(_) => true,
        }
    })
}

/// Whether the committed view of `stream` is no longer the one `state` published: another length,
/// or another object at its end.
pub(super) fn rewritten<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pointer: &CommitPointer,
    state: &FlatPartsState,
    pipeline_id: &str,
    stream: &FlatStream,
    timeout: Duration,
) -> bool {
    let Some(view) = pointer.streams.get(&stream.key) else {
        return false;
    };
    let Some(length) = view_len(view) else {
        return true;
    };
    if state.empty_part {
        return length != 0;
    }
    if length != state.count {
        return true;
    }
    length > 0
        && view_objects_range(
            control,
            pipeline_id,
            &stream.key,
            view,
            length - 1,
            length,
            timeout,
        )
        .map_or(true, |objects| {
            objects.first().map(PublishedIdentity::from) != state.last
        })
}
