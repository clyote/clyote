//! Where the table of a stage is published: beside the tables of its Pipeline, so a person finds
//! it where they find the rest.
//!
//! The first publication of the table decides the folder, and two things keep it: the owner marker
//! of the folder in the control store, which the decision creates, and the publication record,
//! which names it from the first copy on. A table that an earlier release published under its own
//! raw path has a record that names none, and stays there.
//!
//! No folder of one table holds the folder of another: a stage's own folder has an owner marker
//! too, so no table and no stream takes it.
use super::{
    FlatStream, PublishedObjectPort, holds_published_files, raw_stream_prefix, read_state,
};
use clyote_core::commit::{CommitControlPort, safe_commit_error};
use clyote_core::raw_names::{
    RAW_FOLDER_OWNED, RawFolderClaim, STAGE_TABLES, StageHome, claim_raw_folders, owns_raw_folder,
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
/// - its own raw path when the stage's folder is taken too, or when an earlier release left files
///   there.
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
            claim,
            home.stage_id(),
            home.beside(),
            &stage,
            timeout,
        )? && take(control, claim, run.pipeline_id, &within, &table, timeout)?
        {
            stream.home = Some(within);
            return Ok(());
        }
    }
    if take(
        control,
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

/// Claim the one folder of `names` under `raw_path` for `pipeline_id`. `false` when another owns
/// it, or holds one that differs from it only in letter case.
fn take<C: CommitControlPort + ?Sized>(
    control: &mut C,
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
    let claimed = claim(pipeline_id, raw_path, names)
        .and_then(|()| claim_raw_folders(control, pipeline_id, raw_path, names, timeout));
    match claimed {
        Ok(()) => Ok(true),
        Err(RawFolderClaim::Owned { .. } | RawFolderClaim::LetterCase { .. }) => Ok(false),
        Err(RawFolderClaim::Unavailable) => Err(CLAIM_UNAVAILABLE),
    }
}
