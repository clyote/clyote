//! Where the table of a stage is published: beside the tables of its Pipeline, so a person finds
//! it where they find the rest.
//!
//! The first publication of the table decides the folder, and two things keep it: the owner marker
//! of the folder in the control store, which the decision creates, and the publication record,
//! which names it from the first copy on. A table already published under its own raw path has a
//! record that names none, and stays there.
//!
//! No folder of one table holds the folder of another: a stage's own folder has an owner marker
//! too, so no table and no stream takes it.
use super::claim::{Claimant, Published, claim_folder};
use super::{
    FlatStream, PublishedObjectPort, holds_published_files, raw_stream_prefix, read_state,
};
use clyote_core::commit::{CommitControlPort, safe_commit_error};
use clyote_core::raw_names::{
    RAW_FOLDER_OWNED, RawFolderClaim, STAGE_TABLES, StageHome, owns_raw_folder,
};
use std::collections::BTreeMap;
use std::time::Duration;

/// The reason when the owner markers cannot be read or written.
const CLAIM_UNAVAILABLE: &str = "raw_folder_claim_unavailable";

/// The claim of a folder where the files are, beside the one in the control store: the pipeline
/// ID, the raw path and each name by stream key. A bucket has none.
pub type ClaimFolder<'a> =
    dyn FnMut(&str, &str, &BTreeMap<String, String>) -> Result<(), RawFolderClaim> + 'a;

/// The output run that writes a stage's table, as it publishes without its home.
#[derive(Clone, Copy, Debug)]
pub struct TableRun<'a> {
    pub pipeline_id: &'a str,
    pub prefix: &'a str,
    pub raw_path: &'a str,
}

/// Set `stream.home`: the raw path the table of `run` is published under, or `None` for the raw
/// path of its own run. Decided and claimed when nothing published it yet:
///
/// - the Pipeline's raw path, `data/<raw path>/<table>/`;
/// - when a stream, a table of another stage or another owner takes that name, the stage's own
///   folder, `data/<raw path>/<stage>/<table>/`;
/// - its own raw path when the stage's folder is taken too, or when files are there already.
///
/// # Errors
/// The reason class of the publication that stays pending.
pub fn place_stage_table<C, D>(
    control: &mut C,
    data: &mut D,
    run: TableRun<'_>,
    stream: &mut FlatStream,
    home: &StageHome,
    claim: &mut ClaimFolder<'_>,
    timeout: Duration,
) -> Result<(), &'static str>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let (state, written) = read_state(control, run.pipeline_id, stream, timeout)
        .map_err(|error| safe_commit_error(&error))?;
    if written.is_some() {
        stream.home = state.home;
        return Ok(());
    }
    // The tables of a stage lie where the Pipeline's own really are.
    let moved;
    let home = match parent_folder(control, home, timeout)? {
        Some(folder) => {
            moved = home.clone().beside_folder(folder);
            &moved
        }
        None => home,
    };
    let (key, dir) = (stream.key.clone(), stream.dir.clone());
    let table = BTreeMap::from([(key.clone(), dir.clone())]);
    let within = home.within();
    // An earlier attempt that claimed a folder and wrote no record decided already.
    for folder in [home.beside(), within.as_str()] {
        let mine = owns_raw_folder(control, run.pipeline_id, &key, folder, &dir, timeout)
            .map_err(|_| CLAIM_UNAVAILABLE)?;
        if mine == Some(true) {
            stream.home = Some(folder.to_owned());
            return Ok(());
        }
    }
    let former = raw_stream_prefix(run.prefix, run.raw_path, &dir);
    if holds_published_files(data, &former, timeout).map_err(|error| safe_commit_error(&error))? {
        return Ok(());
    }
    if home.name_is_free(&dir)
        && take(
            control,
            data,
            run.prefix,
            claim,
            run.pipeline_id,
            home.beside(),
            &table,
            timeout,
        )?
    {
        stream.home = Some(home.beside().to_owned());
        return Ok(());
    }
    if home.stage_folder_is_free() {
        let stage = BTreeMap::from([(STAGE_TABLES.to_owned(), home.stage_id().to_owned())]);
        if take(
            control,
            data,
            run.prefix,
            claim,
            home.stage_id(),
            home.beside(),
            &stage,
            timeout,
        )? && take(
            control,
            data,
            run.prefix,
            claim,
            run.pipeline_id,
            &within,
            &table,
            timeout,
        )? {
            stream.home = Some(within);
            return Ok(());
        }
    }
    if take(
        control,
        data,
        run.prefix,
        claim,
        run.pipeline_id,
        run.raw_path,
        &table,
        timeout,
    )? {
        Ok(())
    } else {
        Err(RAW_FOLDER_OWNED)
    }
}

/// The folder the records of the extraction put its tables in; `None` when none of its streams
/// has a record.
fn parent_folder<C: CommitControlPort + ?Sized>(
    control: &mut C,
    home: &StageHome,
    timeout: Duration,
) -> Result<Option<String>, &'static str> {
    let Some(parent) = home.parent() else {
        return Ok(None);
    };
    for (key, dir) in &parent.streams {
        let stream = FlatStream {
            key: key.clone(),
            dir: dir.clone(),
            empty_part: None,
            home: None,
        };
        let (state, written) = read_state(control, &parent.pipeline_id, &stream, timeout)
            .map_err(|error| safe_commit_error(&error))?;
        if written.is_some() {
            return Ok(Some(state.home.unwrap_or_else(|| parent.raw_path.clone())));
        }
    }
    Ok(None)
}

/// Claim the one folder of `names` under `raw_path` for `pipeline_id`. `false` when another owns
/// it, or holds one that differs from it only in letter case.
#[allow(clippy::too_many_arguments)]
fn take<C: CommitControlPort + ?Sized, D: PublishedObjectPort + ?Sized>(
    control: &mut C,
    data: &mut D,
    prefix: &str,
    claim: &mut ClaimFolder<'_>,
    pipeline_id: &str,
    raw_path: &str,
    names: &BTreeMap<String, String>,
    timeout: Duration,
) -> Result<bool, &'static str> {
    // The marker is read first: a folder of another owner gets no marker of ours anywhere.
    for (stream, name) in names {
        if owns_raw_folder(control, pipeline_id, stream, raw_path, name, timeout)
            .map_err(|_| CLAIM_UNAVAILABLE)?
            == Some(false)
        {
            return Ok(false);
        }
    }
    let claimed = claim(pipeline_id, raw_path, names).and_then(|()| {
        claim_folder(
            control,
            &mut Published(data),
            Claimant {
                pipeline_id,
                prefix,
                control_place: "",
            },
            raw_path,
            names,
            &mut |_, _| false,
            timeout,
        )
    });
    match claimed {
        Ok(()) => Ok(true),
        Err(RawFolderClaim::Owned { .. } | RawFolderClaim::LetterCase { .. }) => Ok(false),
        Err(RawFolderClaim::Unavailable) => Err(CLAIM_UNAVAILABLE),
    }
}
