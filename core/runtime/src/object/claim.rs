//! The folders a run claims at its destination before the source is read: of each table, and
//! of the files a source lands.
use crate::log;

/// Claim the folders the run publishes to (`<raw_path>/<raw_name>/` under `data/` or `raw/`, with
/// its files under `_files/<raw_name>/` beside them) before the source is read, when it publishes
/// there. A folder another pipeline or stream owns refuses the run.
pub(super) fn claim_raw_folders(
    loaded: &clyote_core::ValidatedConfiguration,
    run_id: &str,
    control: &mut impl clyote_core::commit::CommitControlPort,
    objects: &mut impl clyote_core::execution::ObjectPort,
) -> Result<(), clyote_core::commit::RunFailure> {
    #[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
    let (claimed, spelled) = {
        crate::flat_parts::notice_of_staging(loaded);
        // A table with a folder of its own is claimed at its first publication.
        let claimed = if loaded.table_home.is_none() && crate::flat_parts::declares(loaded) {
            claim_tables(loaded, run_id, control, objects)?
        } else {
            None
        };
        (claimed, crate::flat_parts::spells_flat_parts(loaded))
    };
    #[cfg(not(any(feature = "gcs", feature = "localfs", feature = "object")))]
    let (claimed, spelled) = {
        let _ = objects;
        (None::<Claimed>, false)
    };
    // New tables take their landed files with them; a folder published before keeps its own
    // where they were.
    if loaded.plan.lands_files()
        && let Some(Claimed {
            folder,
            files_stay: false,
        }) = &claimed
        && (folder.starts_with('/') || clyote_core::raw_names::split_step(folder).is_some())
    {
        loaded.plan.land_files_beside(folder);
    }
    // The claim in the control store is of a layout the document spells: a folder published
    // by default is claimed where the files are, and a Pipeline that never wrote `layout`
    // is not refused for a name it was never asked about.
    let spelled = spelled && loaded.table_home.is_none() && loaded.new_data_folder().is_none();
    if !(spelled || loaded.plan.lands_files()) || place_refused(loaded, control) {
        return Ok(());
    }
    // Tables claimed in a folder of their own leave none under the Pipeline's.
    let tables_elsewhere = claimed
        .as_ref()
        .map(|claimed| claimed.folder.as_str())
        .is_some_and(|folder| folder != loaded.raw_path());
    clyote_core::raw_names::claim_raw_folders(
        control,
        &loaded.pipeline_id,
        &loaded.raw_path(),
        &loaded.raw_names(),
        std::time::Duration::from_secs(30),
    )
    .and_then(|()| {
        if tables_elsewhere {
            Ok(())
        } else {
            claim_local_folders(loaded, spelled)
        }
    })
    .map_err(|refusal| refused_folder(loaded, run_id, &loaded.raw_path(), refusal))
}

/// Whether the store refuses the place of the Pipeline's records (`CLY-CONTROL-MOVED`). Nothing
/// is claimed in such a place: the run goes on to its own first read, which reports it.
fn place_refused(
    loaded: &clyote_core::ValidatedConfiguration,
    control: &mut impl clyote_core::commit::CommitControlPort,
) -> bool {
    matches!(
        control.read(
            &clyote_core::commit::pointer_path(&loaded.pipeline_id),
            std::time::Duration::from_secs(30),
        ),
        Err(clyote_core::commit::CommitError::ControlMoved)
    )
}

/// Where the control records of the Pipeline are, as an owner marker keeps it: the `control`
/// block of the destination, else the destination itself.
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
fn control_place(loaded: &clyote_core::ValidatedConfiguration) -> String {
    clyote_core::destinations::destination_document(&loaded.destination_bytes)
        .and_then(|document| document.get("control").map(serde_json::Value::to_string))
        .unwrap_or_else(|| {
            loaded
                .plan
                .destination()
                .map(|destination| {
                    format!(
                        "{}:{}/{}",
                        loaded.destination_type, destination.bucket, destination.prefix
                    )
                })
                .unwrap_or_default()
        })
}

/// The folder the tables of a run were claimed in.
struct Claimed {
    folder: String,
    /// The landed files stay where they were.
    files_stay: bool,
}

/// Claim the folder of every table of the run, before the source is read, and give its name. A
/// Pipeline that has committed nothing is refused a folder that is another's. One that has, and
/// is refused the folder it would take for the first time, takes the next of its own
/// (`data/<pipeline>/`, then `data/<folder>_<pipeline>/`).
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
fn claim_tables(
    loaded: &clyote_core::ValidatedConfiguration,
    run_id: &str,
    control: &mut impl clyote_core::commit::CommitControlPort,
    objects: &mut impl clyote_core::execution::ObjectPort,
) -> Result<Option<Claimed>, clyote_core::commit::RunFailure> {
    use clyote_core::raw_names::RawFolderClaim;
    use clyote_object_store::flat_parts::{FolderRecord, claim, read_folder, write_folder};
    const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
    let Some(destination) = loaded.plan.destination() else {
        return Ok(None);
    };
    if place_refused(loaded, control) {
        return Ok(None);
    }
    let names = loaded.raw_names();
    let raw_path = loaded.raw_path();
    let chosen = loaded.new_data_folder();
    let asked = chosen.map_or_else(|| raw_path.clone(), str::to_owned);
    let (record, generation) = read_folder(control, &loaded.pipeline_id, TIMEOUT).unzip();
    let kept = record.as_ref().filter(|record| record.asked == asked);
    let streams = names
        .iter()
        .map(|(key, dir)| clyote_object_store::flat_parts::FlatStream {
            key: key.clone(),
            dir: dir.clone(),
            empty_part: None,
            home: None,
        })
        .collect::<Vec<_>>();
    // A table published before stays in its folder, and is not claimed anywhere else: only a
    // new one takes the folder the Pipeline asks for now.
    let published = clyote_object_store::flat_parts::published_folders(
        control,
        &loaded.pipeline_id,
        &streams,
        TIMEOUT,
    );
    let mut new_names = names.clone();
    new_names.retain(|_, dir| !published.contains_key(dir));
    let primary = match kept {
        Some(record) => record.folder.clone(),
        // Published under the Pipeline's own folder: its new tables join them.
        None if published.values().any(Option::is_none) => raw_path.clone(),
        None => asked.clone(),
    };
    if let Some(path) = chosen.and_then(|folder| folder.strip_prefix('/'))
        && published
            .values()
            .any(|home| home.as_deref().and_then(|home| home.strip_prefix('/')) != Some(path))
    {
        clyote_core::errln!(
            "notice: tables already published stay where they are; the destination's path {path} is for new tables."
        );
    }
    #[cfg(feature = "localfs")]
    let base = crate::flat_parts::local_base(loaded);
    // The folders of this machine say for themselves whose they are.
    #[cfg(feature = "localfs")]
    let on_machine = base.is_some();
    #[cfg(not(feature = "localfs"))]
    let on_machine = false;
    let pointer = control
        .read(
            &clyote_core::commit::pointer_path(&loaded.pipeline_id),
            TIMEOUT,
        )
        .ok()
        .flatten();
    let seen = pointer.as_ref().map_or(0, |stored| stored.generation);
    let committed = pointer
        .and_then(|stored| clyote_core::commit::parse_pointer_object(&stored).ok())
        .is_some_and(|pointer| !pointer.history.is_empty());
    // A bucket is asked once; a folder of this machine can be removed, so it is looked at again.
    if !on_machine
        && committed
        && let Some(record) = kept
        && new_names.values().all(|dir| record.tables.contains(dir))
    {
        return Ok(Some(Claimed {
            folder: record.folder.clone(),
            files_stay: record.files_stay,
        }));
    }
    // The folders of the tables published before are kept claimed on this machine; a bucket
    // claims them at each publication.
    #[cfg(feature = "localfs")]
    if let Some(base) = &base {
        for (dir, home) in &published {
            let folder = home.clone().unwrap_or_else(|| raw_path.clone());
            let mut theirs = names.clone();
            theirs.retain(|_, held| held == dir);
            clyote_local::claim_data_folders(
                base,
                &destination.prefix,
                &loaded.pipeline_id,
                &folder,
                &theirs,
                crate::flat_parts::control_directory(loaded).as_deref(),
            )
            .map_err(|refusal| refused_folder(loaded, run_id, &folder, refusal))?;
        }
    }
    // With every table published, the landed files lie beside the first of them.
    if new_names.is_empty() {
        let folder = kept.map(|record| record.folder.clone()).unwrap_or_else(|| {
            published
                .values()
                .flatten()
                .next()
                .cloned()
                .unwrap_or_else(|| raw_path.clone())
        });
        let files_stay = record
            .as_ref()
            .map_or(committed, |record| record.files_stay);
        let new = FolderRecord {
            asked,
            folder: folder.clone(),
            tables: names.values().cloned().collect(),
            files_stay,
        };
        if record.as_ref() != Some(&new) {
            write_folder(control, &loaded.pipeline_id, &new, generation, TIMEOUT);
        }
        return Ok(Some(Claimed { folder, files_stay }));
    }
    let candidates = if committed && primary != raw_path {
        claim::candidates(&primary, &loaded.pipeline_id)
    } else {
        vec![primary.clone()]
    };
    let place = control_place(loaded);
    let claimant = claim::Claimant {
        pipeline_id: &loaded.pipeline_id,
        prefix: &destination.prefix,
        control_place: &place,
        seen,
        keeps_case: committed && !on_machine,
    };
    // A Pipeline that committed before there was a record keeps its landed files where they are.
    let files_stay = record
        .as_ref()
        .map_or(committed, |record| record.files_stay);
    #[cfg(feature = "localfs")]
    let records = crate::flat_parts::control_directory(loaded);
    let mut refused = None;
    for folder in &candidates {
        #[cfg(feature = "localfs")]
        let disk = match &base {
            Some(base) => clyote_local::claim_data_folders(
                base,
                &destination.prefix,
                &loaded.pipeline_id,
                folder,
                &new_names,
                records.as_deref(),
            ),
            None => Ok(Vec::new()),
        };
        #[cfg(not(feature = "localfs"))]
        let disk: Result<Vec<std::path::PathBuf>, RawFolderClaim> = Ok(Vec::new());
        // A folder of this machine that cannot be written stops any run; a marker that is out
        // of reach stops only a Pipeline that has committed nothing.
        let (refusal, unwritable) = match disk {
            Err(refusal) => {
                let unwritable = matches!(refusal, RawFolderClaim::Unavailable);
                (refusal, unwritable)
            }
            Ok(written) => {
                let mut none = claim::NoMarkers;
                let mut beside = claim::Staged(&mut *objects);
                let markers: &mut dyn claim::MarkerPort =
                    if on_machine { &mut none } else { &mut beside };
                match claim::claim_folder(
                    control,
                    markers,
                    claimant,
                    folder,
                    &new_names,
                    &mut |control, owner| claim::owns_nothing(control, owner, TIMEOUT),
                    TIMEOUT,
                ) {
                    Ok(()) => {
                        if folder != &primary {
                            clyote_core::errln!(
                                "notice: data/{primary}/ belongs to another Pipeline: this one keeps its tables under data/{folder}/. Set source.alias for a folder of its own."
                            );
                        }
                        let mut tables = record
                            .as_ref()
                            .filter(|record| &record.folder == folder)
                            .map(|record| record.tables.clone())
                            .unwrap_or_default();
                        tables.extend(new_names.values().cloned());
                        let new = FolderRecord {
                            asked: asked.clone(),
                            folder: folder.clone(),
                            tables,
                            files_stay,
                        };
                        if record.as_ref() != Some(&new) {
                            write_folder(control, &loaded.pipeline_id, &new, generation, TIMEOUT);
                        }
                        return Ok(Some(Claimed {
                            folder: folder.clone(),
                            files_stay,
                        }));
                    }
                    Err(refusal) => {
                        // A refused Pipeline gives back what it has just claimed.
                        #[cfg(feature = "localfs")]
                        clyote_local::give_back(&written);
                        #[cfg(not(feature = "localfs"))]
                        let _ = written;
                        (refusal, false)
                    }
                }
            }
        };
        if matches!(refusal, RawFolderClaim::Unavailable) {
            if committed && !unwritable {
                clyote_core::errln!(
                    "notice: data/{folder}/ cannot be claimed (its owner marker is out of reach): the tables stay as they are until it can. Give the identity that access."
                );
                return Ok(Some(Claimed {
                    folder: folder.clone(),
                    files_stay,
                }));
            }
            return Err(refused_folder(loaded, run_id, folder, refusal));
        }
        refused.get_or_insert((folder.clone(), refusal));
    }
    let Some((folder, refusal)) = refused else {
        return Ok(None);
    };
    // The marker named is the one in the way: of the table that is owned, in its own folder.
    if let RawFolderClaim::Owned { folder: owned, .. } = &refusal
        && let Some((above, dir)) = owned.rsplit_once('/')
    {
        let marker = claim::delivery_marker(&destination.prefix, above, dir);
        clyote_core::errln!(
            "notice: if the Pipeline that holds {table} is gone, delete its marker ({address}), move the folder {table} away, and run again.",
            table = crate::flat_parts::table_address(loaded, above, dir),
            address = crate::flat_parts::marker_address(loaded, above, &marker),
        );
    }
    Err(refused_folder(loaded, run_id, &folder, refusal))
}

/// Log a folder refusal and give the run its error.
fn refused_folder(
    loaded: &clyote_core::ValidatedConfiguration,
    run_id: &str,
    folder: &str,
    refusal: clyote_core::raw_names::RawFolderClaim,
) -> clyote_core::commit::RunFailure {
    log::emit(&serde_json::json!({
        "severity": "ERROR",
        "message": "clyote_raw_folder_refused",
        "pipeline_id": loaded.pipeline_id,
        "run_id": run_id,
        "raw_path": folder,
        "reason": refusal.to_string(),
    }));
    let code = match refusal {
        clyote_core::raw_names::RawFolderClaim::Owned { .. }
        | clyote_core::raw_names::RawFolderClaim::LetterCase { .. }
        | clyote_core::raw_names::RawFolderClaim::Nested { .. } => {
            clyote_core::raw_names::RAW_FOLDER_OWNED
        }
        clyote_core::raw_names::RawFolderClaim::Unavailable => "raw_folder_claim_unavailable",
    };
    clyote_core::sources::failure::note_code("commit", "raw_folders", code);
    clyote_core::commit::RunFailure::Execution(code)
}

/// Claim the readable folders of a local destination too: pipelines that each keep their own
/// control state meet only in the folders.
fn claim_local_folders(
    loaded: &clyote_core::ValidatedConfiguration,
    flat_parts: bool,
) -> Result<(), clyote_core::raw_names::RawFolderClaim> {
    #[cfg(feature = "localfs")]
    if (flat_parts || crate::flat_parts::data_root(loaded).is_some())
        && let (Some(base), Some(destination)) = (
            crate::flat_parts::local_base(loaded),
            loaded.plan.destination(),
        )
    {
        return clyote_local::claim_data_folders(
            &base,
            &destination.prefix,
            &loaded.pipeline_id,
            &loaded.raw_path(),
            &loaded.raw_names(),
            crate::flat_parts::control_directory(loaded).as_deref(),
        )
        .map(|_| ());
    }
    #[cfg(not(feature = "localfs"))]
    let _ = (loaded, flat_parts);
    Ok(())
}
