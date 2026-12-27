//! The object-store run and post-commit publication path of the GCS runtime and `clyote-transform run`:
//! one run through the core's commit protocol, staging records as objects with the configured
//! format adapter, plus pre-run field ID loading and post-commit Iceberg snapshot and domain event
//! publication.
use clyote_core::commit::{CommitControlPort, RunManifest};

use crate::budget::AfterRunBudget;
use crate::{log, progress, resources};

/// Run a GCS destination through the core's commit protocol, staging records with the configured
/// format adapter.
#[cfg_attr(
    not(any(feature = "gcs", feature = "localfs", feature = "object")),
    allow(dead_code)
)]
#[allow(clippy::too_many_arguments)]
pub fn run_with_ports(
    loaded: &clyote_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &clyote_core::execution::Limits,
    objects: impl clyote_core::execution::ObjectPort,
    control: &mut impl clyote_core::commit::CommitControlPort,
    http: &mut impl clyote_core::execution::HttpPort,
    secrets: &mut impl clyote_core::execution::SecretPort,
    clock: &mut impl clyote_core::execution::Clock,
    cancellation: &impl clyote_core::execution::CancellationPort,
    lease_policy: clyote_core::commit::LeasePolicy,
) -> Result<(clyote_core::commit::RunManifest, bool), clyote_core::commit::RunFailure> {
    run_staging_parts(
        loaded,
        run_id,
        attempt_id,
        owner,
        limits,
        clyote_formats::BatchLimits::run_default(),
        objects,
        control,
        http,
        secrets,
        clock,
        cancellation,
        lease_policy,
    )
}

/// [`run_with_ports`] with the size of the staged objects given (`parts`).
#[allow(clippy::too_many_arguments)]
pub fn run_staging_parts(
    loaded: &clyote_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &clyote_core::execution::Limits,
    parts: clyote_formats::BatchLimits,
    objects: impl clyote_core::execution::ObjectPort,
    control: &mut impl clyote_core::commit::CommitControlPort,
    http: &mut impl clyote_core::execution::HttpPort,
    secrets: &mut impl clyote_core::execution::SecretPort,
    clock: &mut impl clyote_core::execution::Clock,
    cancellation: &impl clyote_core::execution::CancellationPort,
    lease_policy: clyote_core::commit::LeasePolicy,
) -> Result<(clyote_core::commit::RunManifest, bool), clyote_core::commit::RunFailure> {
    run_staging_parts_with_pins(
        loaded,
        run_id,
        attempt_id,
        owner,
        limits,
        parts,
        objects,
        control,
        http,
        secrets,
        clock,
        cancellation,
        lease_policy,
        &[],
    )
}

/// The dedup buffer for a run with a known instance limit, capped by its actual run budget.
/// Otherwise the run budget picks the writer limit (`clyote_formats::buffer_limit_for_run_budget`).
fn deduplicated_buffer_limit(loaded: &clyote_core::ValidatedConfiguration) -> Option<usize> {
    let deduplicates = loaded
        .plan
        .selected_destination_write_modes()
        .iter()
        .any(|mode| mode.is_deduplicated());
    deduplicates
        .then(|| resources::dedup_buffer_limit(loaded.plan.resources().memory_bytes))
        .flatten()
}

/// The writer buffer limit configured for `loaded` in `run_staging_parts_prepared`.
pub fn sink_buffer_limit(loaded: &clyote_core::ValidatedConfiguration) -> usize {
    deduplicated_buffer_limit(loaded).unwrap_or_else(|| {
        clyote_formats::buffer_limit_for_run_budget(loaded.plan.resources().memory_bytes)
    })
}

/// [`run_staging_parts`] that also holds the destination credential pins the run must keep.
#[allow(clippy::too_many_arguments)]
pub fn run_staging_parts_with_pins(
    loaded: &clyote_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &clyote_core::execution::Limits,
    parts: clyote_formats::BatchLimits,
    objects: impl clyote_core::execution::ObjectPort,
    control: &mut impl clyote_core::commit::CommitControlPort,
    http: &mut impl clyote_core::execution::HttpPort,
    secrets: &mut impl clyote_core::execution::SecretPort,
    clock: &mut impl clyote_core::execution::Clock,
    cancellation: &impl clyote_core::execution::CancellationPort,
    lease_policy: clyote_core::commit::LeasePolicy,
    destination_pins: &[clyote_core::execution::DestinationSecretPin],
) -> Result<(clyote_core::commit::RunManifest, bool), clyote_core::commit::RunFailure> {
    // Opened before the run, because the sink closure below cannot also borrow `secrets`.
    let prepared = prepare_iceberg_catalog(loaded, secrets)?;
    run_staging_parts_prepared(
        loaded,
        run_id,
        attempt_id,
        owner,
        limits,
        parts,
        objects,
        control,
        http,
        secrets,
        clock,
        cancellation,
        lease_policy,
        destination_pins,
        prepared,
    )
}

/// Decode one committed object of a stream's view into output rows a batch at a time, for
/// `clyote repair plan --count data` and `--count source`.
pub fn visit_committed_rows(
    object: &clyote_core::execution::CommittedObject<'_>,
    on_rows: &mut dyn FnMut(
        &[serde_json::Value],
    ) -> Result<(), clyote_core::execution::ExecutionError>,
) -> Result<(), clyote_core::execution::ExecutionError> {
    const DECODE_MEMORY: usize = 1024 * 1024 * 1024;
    const DECODE_BATCH: usize = 8192;
    let records = usize::try_from(object.records)
        .map_err(|_| clyote_core::execution::ExecutionError::Budget)?;
    clyote_formats::decode_committed_records_batched(
        object.format,
        object.bytes,
        object.schema_document,
        object.identity,
        object.bytes.len(),
        records.max(1),
        DECODE_MEMORY,
        DECODE_BATCH,
        |batch| on_rows(batch),
    )
}

/// [`run_staging_parts_with_pins`] with the Iceberg catalog already opened.
#[allow(clippy::too_many_arguments)]
pub fn run_staging_parts_prepared(
    loaded: &clyote_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &clyote_core::execution::Limits,
    parts: clyote_formats::BatchLimits,
    objects: impl clyote_core::execution::ObjectPort,
    control: &mut impl clyote_core::commit::CommitControlPort,
    http: &mut impl clyote_core::execution::HttpPort,
    secrets: &mut impl clyote_core::execution::SecretPort,
    clock: &mut impl clyote_core::execution::Clock,
    cancellation: &impl clyote_core::execution::CancellationPort,
    lease_policy: clyote_core::commit::LeasePolicy,
    destination_pins: &[clyote_core::execution::DestinationSecretPin],
    prepared: Option<Box<dyn clyote_iceberg::IcebergCatalog + Send>>,
) -> Result<(clyote_core::commit::RunManifest, bool), clyote_core::commit::RunFailure> {
    #[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
    let checkpoint_publication =
        crate::flat_parts::destination_checkpoint_publication(loaded, run_id);
    #[cfg(not(any(feature = "gcs", feature = "localfs", feature = "object")))]
    let checkpoint_publication = None;
    run_staging_parts_prepared_with_checkpoint_publication(
        loaded,
        run_id,
        attempt_id,
        owner,
        limits,
        parts,
        objects,
        control,
        http,
        secrets,
        clock,
        cancellation,
        lease_policy,
        destination_pins,
        prepared,
        checkpoint_publication,
    )
}

/// Run with a caller-supplied publisher of committed checkpoint views.
#[allow(clippy::too_many_arguments)]
pub fn run_staging_parts_prepared_with_checkpoint_publication(
    loaded: &clyote_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &clyote_core::execution::Limits,
    parts: clyote_formats::BatchLimits,
    objects: impl clyote_core::execution::ObjectPort,
    control: &mut impl clyote_core::commit::CommitControlPort,
    http: &mut impl clyote_core::execution::HttpPort,
    secrets: &mut impl clyote_core::execution::SecretPort,
    clock: &mut impl clyote_core::execution::Clock,
    cancellation: &impl clyote_core::execution::CancellationPort,
    lease_policy: clyote_core::commit::LeasePolicy,
    destination_pins: &[clyote_core::execution::DestinationSecretPin],
    prepared: Option<Box<dyn clyote_iceberg::IcebergCatalog + Send>>,
    checkpoint_publication: Option<progress::CheckpointPublication>,
) -> Result<(clyote_core::commit::RunManifest, bool), clyote_core::commit::RunFailure> {
    let mut objects = objects;
    claim_raw_folders(loaded, run_id, control, &mut objects)?;
    // Test only: `CLYOTE_TEST_ABORT_AT=after_upload` stops the process after the first staged upload.
    #[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
    let objects = crate::flat_parts::AbortAfterUpload::new(objects);
    clyote_core::commit::run_object_with_destination_pins(
        loaded,
        run_id,
        attempt_id,
        owner,
        limits,
        |destination| {
            let selected_indices = loaded
                .plan
                .selected_stream_descriptors()
                .iter()
                .map(|stream| stream.source_index)
                .collect::<Vec<_>>();
            let streams = loaded.plan.selected_stream_descriptors();
            let primary_keys = streams
                .iter()
                .map(|stream| (stream.source_index, stream.primary_key_paths.clone()))
                .collect();
            // A repair of an `append_deduped` stream buffers each window and merges it into the
            // view at its end, in memory, instead of staging the window as it is.
            let merges_windows = loaded.plan.repair().is_some_and(|repair| {
                repair.write_mode == clyote_core::commit::WriteMode::AppendDeduped
            });
            let sink = clyote_formats::ConfiguredRecordSink::new_for_selection(
                objects,
                destination,
                loaded.pipeline_id.clone(),
                run_id.to_owned(),
                attempt_id.to_owned(),
                parts,
                &selected_indices,
            )?
            .with_primary_keys(primary_keys)
            .with_checkpoints(
                loaded.commit_granularity == clyote_core::CommitGranularity::Window
                    || (loaded.plan.repair().is_some() && !merges_windows),
            )?
            .with_page_confirmation(loaded.plan.resumes_full_refresh())?;
            let sink = with_pre_run_field_ids(sink, loaded, run_id, prepared)?;
            let sink = sink.with_buffer_limit(sink_buffer_limit(loaded))?;
            // The deduplicating merge spills to local files: under `CLYOTE_DEDUP_SPILL_DIR`, or under
            // the system's temporary directory when the variable is unset. `incremental_merge`
            // is an in-memory merge, so a destination that asks for it spills only when the
            // variable says so.
            let spill = resources::dedup_spill()
                .filter(|_| !merges_windows)
                .or_else(|| {
                    if merges_windows {
                        return None;
                    }
                    let in_memory = loaded
                        .plan
                        .destination()
                        .is_some_and(|destination| destination.incremental_merge);
                    if in_memory {
                        None
                    } else {
                        resources::default_dedup_spill()
                    }
                });
            // The error names the variable only: a folder of `settings.yaml` is said here.
            let sink = sink
                .with_dedup_spill(spill.as_ref())
                .inspect_err(|error| {
                    if resources::spill_named_by_settings() {
                        log::emit(&serde_json::json!({
                            "severity": "ERROR",
                            "message": clyote_core::product::event::RUN_DEDUP_REFUSED,
                            "code": error.to_string(),
                            "run_id": run_id,
                            "pipeline_id": loaded.pipeline_id,
                            "reason": "resources.dedup_spill_dir of settings.yaml is no directory the run can write",
                        }));
                    }
                })?;
            let sink = sink.with_write_parallelism(loaded.write_parallelism);
            let raw_names = loaded.raw_names();
            let raw_path = loaded.raw_path();
            let discovered = loaded.plan.discover_streams_by_index();
            let context = streams
                .iter()
                .filter_map(|stream| {
                    let name = discovered.get(&stream.source_index)?.name.clone();
                    let raw_name = raw_names.get(&stream.stream_key)?.clone();
                    Some((stream.source_index, name, raw_path.clone(), raw_name))
                })
                .collect::<Vec<_>>();
            let partitioned = streams
                .iter()
                .filter(|stream| {
                    loaded.plan.destination().is_some_and(|destination| {
                        destination
                            .date_partitioning_of(stream.source_index)
                            .is_some()
                    })
                })
                .map(|stream| stream.source_index)
                .collect::<Vec<_>>();
            Ok(progress::ProgressSink::new(
                sink,
                run_id,
                &loaded.pipeline_id,
                streams
                    .iter()
                    .map(|stream| (stream.source_index, stream.stream_key.as_str())),
                Box::new(|event| log::emit(&event)),
            )
            .with_stream_context(context)
            .with_partitioned_streams(partitioned)
            .with_checkpoint_publication(checkpoint_publication))
        },
        control,
        http,
        secrets,
        clock,
        cancellation,
        lease_policy,
        destination_pins,
    )
}

/// Claim the folders the run publishes to (`<raw_path>/<raw_name>/` under `data/` or `raw/`, with
/// its files under `_files/<raw_name>/` beside them) before the source is read, when it publishes
/// there. A folder another pipeline or stream owns refuses the run.
fn claim_raw_folders(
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

/// The REST catalog of an Iceberg destination, opened before the run with its credential read. A
/// credential that does not resolve fails the run before any table or object effect. `None` for any
/// other destination.
#[cfg(feature = "iceberg-rest")]
pub fn prepare_iceberg_catalog(
    loaded: &clyote_core::ValidatedConfiguration,
    secrets: &mut impl clyote_core::execution::SecretPort,
) -> Result<Option<Box<dyn clyote_iceberg::IcebergCatalog + Send>>, clyote_core::commit::RunFailure>
{
    crate::iceberg_publication::prepare_catalog(loaded, secrets).map_err(|reason| {
        crate::iceberg_publication::failure::failed(
            crate::iceberg_publication::failure::step::CATALOG_OPEN,
            &reason,
            "iceberg_catalog",
        );
        clyote_core::commit::RunFailure::Execution("iceberg_catalog")
    })
}

/// [`prepare_iceberg_catalog`] using a caller-supplied catalog HTTP transport (for tests).
#[cfg(feature = "iceberg-rest")]
pub fn prepare_iceberg_catalog_with<H>(
    loaded: &clyote_core::ValidatedConfiguration,
    secrets: &mut impl clyote_core::execution::SecretPort,
    http: H,
) -> Result<Option<Box<dyn clyote_iceberg::IcebergCatalog + Send>>, clyote_core::commit::RunFailure>
where
    H: clyote_iceberg::rest::CatalogHttpPort + Send + 'static,
{
    crate::iceberg_publication::prepare_catalog_with(loaded, secrets, http).map_err(|reason| {
        crate::iceberg_publication::failure::failed(
            crate::iceberg_publication::failure::step::CATALOG_OPEN,
            &reason,
            "iceberg_catalog",
        );
        clyote_core::commit::RunFailure::Execution("iceberg_catalog")
    })
}

/// A build without `iceberg-rest` opens no catalog. A REST catalog there is refused as not compiled.
#[cfg(not(feature = "iceberg-rest"))]
pub fn prepare_iceberg_catalog(
    loaded: &clyote_core::ValidatedConfiguration,
    _secrets: &mut impl clyote_core::execution::SecretPort,
) -> Result<Option<Box<dyn clyote_iceberg::IcebergCatalog + Send>>, clyote_core::commit::RunFailure>
{
    let rest = clyote_core::destinations::destination_document(&loaded.destination_bytes)
        .and_then(|document| {
            document
                .pointer("/iceberg/catalog/type")
                .and_then(serde_json::Value::as_str)
                .map(|kind| kind == "rest")
        })
        .unwrap_or(false);
    if rest {
        Err(clyote_core::commit::RunFailure::Execution(
            "adapter_not_compiled",
        ))
    } else {
        Ok(None)
    }
}

fn declares_iceberg(loaded: &clyote_core::ValidatedConfiguration) -> bool {
    clyote_iceberg::declares_iceberg_table(&loaded.destination_bytes)
}

/// Reads an Iceberg destination's pre-run table metadata (including its `main` snapshot run ID
/// and carried REST catalog) for an idle output retry without opening a record sink. No-op for any
/// non-Iceberg destination; refuses when built without `iceberg-rest`.
pub fn iceberg_prepare_idle_run(
    loaded: &clyote_core::ValidatedConfiguration,
    run_id: &str,
    prepared: Option<Box<dyn clyote_iceberg::IcebergCatalog + Send>>,
    budget: AfterRunBudget,
) -> Result<(), clyote_core::commit::RunFailure> {
    #[cfg(feature = "iceberg-rest")]
    {
        crate::iceberg_publication::pre_run_field_ids_within(loaded, run_id, prepared, budget)
            .map(|_| ())
            .map_err(|reason| {
                crate::iceberg_publication::failure::failed(
                    crate::iceberg_publication::failure::step::PRE_RUN,
                    &reason,
                    "iceberg_catalog",
                );
                clyote_core::commit::RunFailure::Execution("iceberg_catalog")
            })
    }
    #[cfg(not(feature = "iceberg-rest"))]
    {
        let _ = (run_id, prepared, budget);
        if declares_iceberg(loaded) {
            Err(clyote_core::commit::RunFailure::Execution(
                "adapter_not_compiled",
            ))
        } else {
            Ok(())
        }
    }
}

/// Drops any pre-run Iceberg table metadata cached for `run_id` when publication is skipped after
/// preparing it (for example after cancellation or deadline expiry). No-op without `iceberg-rest`.
pub fn forget_iceberg_pre_run(run_id: &str) {
    #[cfg(feature = "iceberg-rest")]
    crate::iceberg_publication::forget_pre_run(run_id);
    #[cfg(not(feature = "iceberg-rest"))]
    let _ = run_id;
}

/// Gives the run's sink the Iceberg field IDs of each selected stream's table, loaded before the run.
/// The sink stays as it is for any other destination. A destination that declares an Iceberg table
/// fails closed in a build without the `iceberg-rest` feature.
fn with_pre_run_field_ids<O: clyote_core::execution::ObjectPort>(
    sink: clyote_formats::ConfiguredRecordSink<O>,
    loaded: &clyote_core::ValidatedConfiguration,
    run_id: &str,
    prepared: Option<Box<dyn clyote_iceberg::IcebergCatalog + Send>>,
) -> Result<clyote_formats::ConfiguredRecordSink<O>, clyote_core::execution::ExecutionError> {
    #[cfg(feature = "iceberg-rest")]
    {
        crate::iceberg_publication::with_pre_run_field_ids(sink, loaded, run_id, prepared).map_err(
            |reason| {
                crate::iceberg_publication::failure::say(
                    crate::iceberg_publication::failure::step::FIELD_IDS,
                    &reason,
                );
                clyote_core::sources::failure::note_failure(
                    crate::iceberg_publication::failure::COMPONENT,
                    crate::iceberg_publication::failure::step::FIELD_IDS,
                    &clyote_core::execution::ExecutionError::Sink,
                );
                clyote_core::execution::ExecutionError::Sink
            },
        )
    }
    #[cfg(not(feature = "iceberg-rest"))]
    {
        let _ = (run_id, prepared);
        if declares_iceberg(loaded) {
            Err(clyote_core::execution::ExecutionError::Configuration)
        } else {
            Ok(sink)
        }
    }
}

/// Where the events cursor stood before the run, as the events baseline read it: `None` without an
/// `events` block.
#[cfg(feature = "events")]
pub type EventsBefore = Option<clyote_core::events::CursorBefore>;
/// A build without events has no cursor.
#[cfg(not(feature = "events"))]
pub type EventsBefore = ();

/// Records the pre-commit events baseline when the `events` feature is compiled in. Refused
/// before any commit if invalid or unreadable.
pub fn events_prepare_run<C: CommitControlPort>(
    control: &mut C,
    pipeline_id: &str,
    destination_bytes: &[u8],
) -> Result<EventsBefore, &'static str> {
    #[cfg(feature = "events")]
    {
        crate::events::prepare_run(control, pipeline_id, destination_bytes)
    }
    #[cfg(not(feature = "events"))]
    {
        let _ = (control, pipeline_id, destination_bytes);
        Ok(())
    }
}

/// The reasons the pending events of a publication name, as ` (reason, reason)`; empty when none does.
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
fn pending_reasons(events: &[serde_json::Value]) -> String {
    let mut reasons: Vec<&str> = events
        .iter()
        .filter_map(|event| event.get("reason").and_then(serde_json::Value::as_str))
        .collect();
    reasons.sort_unstable();
    reasons.dedup();
    if reasons.is_empty() {
        String::new()
    } else {
        format!(" ({})", reasons.join(", "))
    }
}

/// Which post-commit publications a run makes.
#[derive(Debug, PartialEq, Eq)]
struct Publications {
    iceberg: bool,
    events: bool,
}

/// After a commit, every publication. After an idle run, which committed nothing, only those still
/// pending for the run whose commit the pointer shows: a snapshot or events an earlier run left
/// behind. The two checks read what the run read before it ran, with no other request, so an idle
/// run with nothing pending makes no publication request at all.
fn publications(
    manifest: &RunManifest,
    iceberg_pending: impl FnOnce(Option<&str>) -> bool,
    events_pending: impl FnOnce(Option<&str>) -> bool,
) -> Publications {
    match &manifest.idle {
        None => Publications {
            iceberg: true,
            events: true,
        },
        Some(idle) => {
            let newest = idle.newest_committed_run.as_deref();
            Publications {
                iceberg: iceberg_pending(newest),
                events: events_pending(newest),
            }
        }
    }
}

/// What follows a GCS or transform output run: its flat parts, its Iceberg snapshot, then its domain
/// events.
/// Events follow the destination's configured raw file or snapshot publication. An idle run
/// can finish what an earlier run left pending (see [`publications`]) and records what it
/// published in its manifest.
pub fn publish_after_run<C: CommitControlPort>(
    control: &mut C,
    loaded: &clyote_core::ValidatedConfiguration,
    manifest: &mut RunManifest,
    run_id: &str,
    events_before: EventsBefore,
) {
    publish_after_run_within(
        control,
        loaded,
        manifest,
        run_id,
        events_before,
        AfterRunBudget::unbounded(),
    );
}

/// [`publish_after_run`] that ends by `budget`: the three publications share it, every storage
/// call is clamped to what is left, and what is not finished by then is pending for the next run.
pub fn publish_after_run_within<C: CommitControlPort>(
    control: &mut C,
    loaded: &clyote_core::ValidatedConfiguration,
    manifest: &mut RunManifest,
    run_id: &str,
    events_before: EventsBefore,
    budget: AfterRunBudget,
) {
    after_run(
        control,
        loaded,
        manifest,
        run_id,
        events_before,
        budget,
        budget,
    );
}

/// [`publish_after_run`] whose tables end by `tables`, the run's own deadline: what is left of
/// them goes to the next run, with what was copied kept.
pub fn publish_after_run_by<C: CommitControlPort>(
    control: &mut C,
    loaded: &clyote_core::ValidatedConfiguration,
    manifest: &mut RunManifest,
    run_id: &str,
    events_before: EventsBefore,
    tables: AfterRunBudget,
) {
    after_run(
        control,
        loaded,
        manifest,
        run_id,
        events_before,
        tables,
        AfterRunBudget::unbounded(),
    );
}

/// The publications after a run: the flat parts within `tables`, the snapshot and the events
/// within `budget`.
fn after_run<C: CommitControlPort>(
    control: &mut C,
    loaded: &clyote_core::ValidatedConfiguration,
    manifest: &mut RunManifest,
    run_id: &str,
    events_before: EventsBefore,
    tables: AfterRunBudget,
    budget: AfterRunBudget,
) {
    // Without the publications that draw on it, the budget has nothing to bound.
    let _ = (&budget, &tables);
    // Events that ran out of budget are pending: the run says so, as it does for the raw files.
    #[cfg(feature = "events")]
    let events_ran_out = std::cell::Cell::new(false);
    publish_after_run_inner(
        control,
        loaded,
        manifest,
        run_id,
        events_before,
        #[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
        |control, loaded, manifest, run_id| {
            crate::flat_parts::publish_after_run_within(control, loaded, manifest, run_id, tables)
        },
        #[cfg(feature = "iceberg-rest")]
        |control, loaded, manifest, run_id| {
            crate::iceberg_publication::publish_after_commit_within(
                control, loaded, manifest, run_id, budget,
            )
        },
        #[cfg(feature = "events")]
        |control, loaded, manifest, run_id, durable_through| {
            let published = crate::events::publish_after_commit_within(
                control,
                loaded,
                manifest,
                run_id,
                durable_through,
                budget,
            );
            events_ran_out.set(budget.is_exhausted());
            published
        },
    );
    #[cfg(feature = "events")]
    if events_ran_out.get() {
        manifest.publication_warnings.push(format!(
            "Domain events publication pending ({}). A later successful run can send the events that are left.",
            crate::budget::BUDGET_EXHAUSTED
        ));
    }
}

/// [`publish_after_run_within`] with a caller-supplied store for the flat parts (for tests): the
/// same publication path and the same reporting, over a store the test holds.
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
pub fn publish_after_run_with_flat_parts_within<
    C: CommitControlPort,
    D: clyote_object_store::flat_parts::PublishedObjectPort,
>(
    control: &mut C,
    data: &mut D,
    loaded: &clyote_core::ValidatedConfiguration,
    manifest: &mut RunManifest,
    run_id: &str,
    events_before: EventsBefore,
    budget: AfterRunBudget,
) {
    publish_after_run_inner(
        control,
        loaded,
        manifest,
        run_id,
        events_before,
        |control, loaded, manifest, run_id| {
            crate::flat_parts::publish_after_run_with_budget(
                control, data, loaded, manifest, run_id, budget,
            )
        },
        #[cfg(feature = "iceberg-rest")]
        |control, loaded, manifest, run_id| {
            crate::iceberg_publication::publish_after_commit_within(
                control, loaded, manifest, run_id, budget,
            )
        },
        #[cfg(feature = "events")]
        |control, loaded, manifest, run_id, durable_through| {
            crate::events::publish_after_commit_within(
                control,
                loaded,
                manifest,
                run_id,
                durable_through,
                budget,
            )
        },
    );
}

/// [`publish_after_run`] with a caller-supplied domain event publisher (for tests).
#[cfg(feature = "events")]
pub fn publish_after_run_with_publisher<
    C: CommitControlPort,
    P: clyote_core::events::EventPublisher,
>(
    control: &mut C,
    loaded: &clyote_core::ValidatedConfiguration,
    manifest: &mut RunManifest,
    run_id: &str,
    events_before: EventsBefore,
    publisher: &mut P,
) {
    publish_after_run_inner(
        control,
        loaded,
        manifest,
        run_id,
        events_before,
        #[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
        crate::flat_parts::publish_after_run,
        #[cfg(feature = "iceberg-rest")]
        |control, loaded, manifest, run_id| {
            crate::iceberg_publication::publish_after_commit(control, loaded, manifest, run_id)
        },
        |control, loaded, manifest, run_id, durable_through| {
            crate::events::publish_after_commit_with(
                control,
                loaded,
                manifest,
                run_id,
                durable_through,
                publisher,
            )
        },
    );
}

/// [`publish_after_run`] with a caller-supplied store for the flat parts and a caller-supplied
/// domain event publisher (for tests).
#[cfg(all(
    feature = "events",
    any(feature = "gcs", feature = "localfs", feature = "object")
))]
pub fn publish_after_run_with_flat_parts_and_publisher<
    C: CommitControlPort,
    D: clyote_object_store::flat_parts::PublishedObjectPort,
    P: clyote_core::events::EventPublisher,
>(
    control: &mut C,
    data: &mut D,
    loaded: &clyote_core::ValidatedConfiguration,
    manifest: &mut RunManifest,
    run_id: &str,
    events_before: EventsBefore,
    publisher: &mut P,
) {
    publish_after_run_inner(
        control,
        loaded,
        manifest,
        run_id,
        events_before,
        |control, loaded, manifest, run_id| {
            crate::flat_parts::publish_after_run_with(control, data, loaded, manifest, run_id)
        },
        #[cfg(feature = "iceberg-rest")]
        |control, loaded, manifest, run_id| {
            crate::iceberg_publication::publish_after_commit(control, loaded, manifest, run_id)
        },
        |control, loaded, manifest, run_id, durable_through| {
            crate::events::publish_after_commit_with(
                control,
                loaded,
                manifest,
                run_id,
                durable_through,
                publisher,
            )
        },
    );
}

/// [`publish_after_run`] with a caller-supplied Iceberg object store (for tests).
#[cfg(feature = "iceberg-rest")]
pub fn publish_after_run_with_iceberg_objects<
    C: CommitControlPort,
    O: clyote_core::execution::ObjectPort + clyote_iceberg::TableObjectRead,
>(
    control: &mut C,
    loaded: &clyote_core::ValidatedConfiguration,
    manifest: &mut RunManifest,
    run_id: &str,
    events_before: EventsBefore,
    iceberg_objects: &mut O,
) {
    publish_after_run_inner(
        control,
        loaded,
        manifest,
        run_id,
        events_before,
        #[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
        crate::flat_parts::publish_after_run,
        |control, loaded, manifest, run_id| {
            crate::iceberg_publication::publish_after_commit_with_objects(
                control,
                loaded,
                manifest,
                run_id,
                Some(iceberg_objects),
            )
        },
        #[cfg(feature = "events")]
        |control, loaded, manifest, run_id, durable_through| {
            crate::events::publish_after_commit(control, loaded, manifest, run_id, durable_through)
        },
    );
}

/// [`publish_after_run`] for a destination whose own object store carries its Iceberg snapshot: the
/// manifests are written to, and read back from, `objects`, the store of the destination's bucket. A
/// build without the `iceberg-rest` feature publishes no snapshot and ignores `objects`.
pub fn publish_after_run_with_objects<
    C: CommitControlPort,
    O: clyote_core::execution::ObjectPort + clyote_iceberg::TableObjectRead,
>(
    control: &mut C,
    loaded: &clyote_core::ValidatedConfiguration,
    manifest: &mut RunManifest,
    run_id: &str,
    events_before: EventsBefore,
    objects: &mut O,
) {
    #[cfg(feature = "iceberg-rest")]
    publish_after_run_with_iceberg_objects(
        control,
        loaded,
        manifest,
        run_id,
        events_before,
        objects,
    );
    #[cfg(not(feature = "iceberg-rest"))]
    {
        let _ = objects;
        publish_after_run(control, loaded, manifest, run_id, events_before);
    }
}

/// [`publish_after_run`] with both a caller-supplied Iceberg object store and event publisher (for
/// tests).
#[cfg(all(feature = "events", feature = "iceberg-rest"))]
pub fn publish_after_run_with<
    C: CommitControlPort,
    O: clyote_core::execution::ObjectPort + clyote_iceberg::TableObjectRead,
    P: clyote_core::events::EventPublisher,
>(
    control: &mut C,
    loaded: &clyote_core::ValidatedConfiguration,
    manifest: &mut RunManifest,
    run_id: &str,
    events_before: EventsBefore,
    iceberg_objects: &mut O,
    publisher: &mut P,
) {
    publish_after_run_inner(
        control,
        loaded,
        manifest,
        run_id,
        events_before,
        #[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
        crate::flat_parts::publish_after_run,
        |control, loaded, manifest, run_id| {
            crate::iceberg_publication::publish_after_commit_with_objects(
                control,
                loaded,
                manifest,
                run_id,
                Some(iceberg_objects),
            )
        },
        |control, loaded, manifest, run_id, durable_through| {
            crate::events::publish_after_commit_with(
                control,
                loaded,
                manifest,
                run_id,
                durable_through,
                publisher,
            )
        },
    );
}

// Each publication step is a parameter that exists only when its feature is on, so the count reaches
// eight in a build with every one of them and stays under the limit in each smaller build.
#[allow(clippy::too_many_arguments)]
fn publish_after_run_inner<C: CommitControlPort>(
    control: &mut C,
    loaded: &clyote_core::ValidatedConfiguration,
    manifest: &mut RunManifest,
    run_id: &str,
    events_before: EventsBefore,
    #[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
    publish_flat_parts: impl FnOnce(
        &mut C,
        &clyote_core::ValidatedConfiguration,
        &RunManifest,
        &str,
    ) -> crate::flat_parts::AfterCommit,
    #[cfg(feature = "iceberg-rest")]
    publish_iceberg: impl FnOnce(
        &mut C,
        &clyote_core::ValidatedConfiguration,
        &RunManifest,
        &str,
    ) -> crate::iceberg_publication::AfterCommit,
    #[cfg(feature = "events")] publish_events: impl FnOnce(
        &mut C,
        &clyote_core::ValidatedConfiguration,
        &RunManifest,
        &str,
        Option<&str>,
    ) -> u64,
) {
    // Flat parts first: a reader of the external table sees a commit before its events go out.
    #[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
    let raw = publish_flat_parts(control, loaded, manifest, run_id);
    #[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
    let raw_pending = {
        let pending = !raw.pending_events.is_empty();
        let reasons = pending_reasons(&raw.pending_events);
        manifest.table_folders.extend(raw.folders.clone());
        raw.emit_pending_events();
        if pending {
            let next = if reasons.contains(clyote_object_store::flat_parts::NAME_TAKEN) {
                format!(
                    "For {}: {}.",
                    clyote_object_store::flat_parts::NAME_TAKEN,
                    crate::flat_parts::IN_THE_WAY
                )
            } else if reasons.contains(clyote_core::raw_names::RAW_FOLDER_OWNED) {
                format!(
                    "For {}: {}.",
                    clyote_core::raw_names::RAW_FOLDER_OWNED,
                    crate::flat_parts::OWNED_ELSEWHERE
                )
            } else {
                "A later successful run can finish publishing the current view.".to_owned()
            };
            manifest
                .publication_warnings
                .push(format!("Flat parts publication pending{reasons}. {next}"));
        }
        // Events wait for the tables where the document asks for them. A Pipeline that never
        // wrote `layout` got them without any, and keeps getting them.
        pending && crate::flat_parts::spells_flat_parts(loaded)
    };
    #[cfg(all(
        any(feature = "gcs", feature = "localfs", feature = "object"),
        feature = "events"
    ))]
    let flat_parts = crate::flat_parts::declares(loaded);
    #[cfg(not(any(feature = "gcs", feature = "localfs", feature = "object")))]
    let raw_pending = false;
    #[cfg(feature = "iceberg-rest")]
    let iceberg_pending =
        |newest: Option<&str>| crate::iceberg_publication::pending_for_idle(run_id, newest);
    #[cfg(not(feature = "iceberg-rest"))]
    let iceberg_pending = |_: Option<&str>| false;
    #[cfg(feature = "events")]
    let events_pending = |newest: Option<&str>| {
        events_before
            .as_ref()
            .is_some_and(|before| before.pending(newest))
    };
    #[cfg(not(feature = "events"))]
    let events_pending = |_: Option<&str>| {
        let () = events_before;
        false
    };
    let publish = publications(manifest, iceberg_pending, events_pending);
    #[cfg(all(feature = "otel", any(feature = "events", feature = "iceberg-rest")))]
    let _publish_span = (publish.iceberg || publish.events)
        .then(|| clyote_core::telemetry::Phase::start("clyote.publish"));
    #[cfg(feature = "iceberg-rest")]
    let snapshot = if publish.iceberg {
        publish_iceberg(control, loaded, manifest, run_id)
    } else {
        // Nothing to publish: the catalog already shows the newest committed run. Pass that
        // verified run as `durable_through` (or `durable = false` if no run has committed) so a
        // commit interleaved between the idle check and the events walk waits for its own
        // snapshot before its events go out.
        crate::iceberg_publication::forget_pre_run(run_id);
        let (durable, durable_through) = if declares_iceberg(loaded) {
            match manifest
                .idle
                .as_ref()
                .and_then(|idle| idle.newest_committed_run.clone())
            {
                Some(run) => (true, Some(run)),
                None => (false, None),
            }
        } else {
            (true, None)
        };
        crate::iceberg_publication::AfterCommit {
            durable,
            durable_through,
            listing_events: Vec::new(),
            pending_events: Vec::new(),
            pending_reason: None,
            published: 0,
        }
    };
    #[cfg(feature = "iceberg-rest")]
    for event in snapshot
        .listing_events
        .iter()
        .chain(&snapshot.pending_events)
    {
        log::emit(event);
    }
    #[cfg(feature = "iceberg-rest")]
    let durable = snapshot.durable;
    #[cfg(feature = "iceberg-rest")]
    let durable_through = snapshot.durable_through;
    #[cfg(not(feature = "iceberg-rest"))]
    let durable = true;
    #[cfg(not(feature = "iceberg-rest"))]
    let durable_through: Option<String> = None;
    // When raw files are required, cap the event walk at the run the caller observed.
    // The current pointer may advance again between publication and the event walk.
    #[cfg(feature = "events")]
    let raw_through = if flat_parts {
        match &manifest.idle {
            Some(idle) => idle.newest_committed_run.as_deref(),
            None => Some(manifest.run_id.as_str()),
        }
    } else {
        None
    };
    #[cfg(feature = "events")]
    let events_published =
        if durable && !raw_pending && (!flat_parts || raw_through.is_some()) && publish.events {
            publish_events(
                control,
                loaded,
                manifest,
                run_id,
                // A verified snapshot run is never newer than the raw cap, so it binds first.
                durable_through.as_deref().or(raw_through),
            )
        } else {
            0
        };
    #[cfg(not(feature = "events"))]
    let events_published = 0;
    // A snapshot that is not in the catalog is reported with its reason, as the raw publication is.
    #[cfg(feature = "iceberg-rest")]
    if let Some(reason) = &snapshot.pending_reason {
        manifest.publication_warnings.push(format!(
            "Iceberg snapshot publication pending ({reason}). A later successful run can finish publishing it."
        ));
    }
    // While the snapshot is pending, the events wait for it, and the run logs that they do.
    #[cfg(all(feature = "events", feature = "iceberg-rest"))]
    if publish.events
        && !durable
        && let Some(reason) = &snapshot.pending_reason
    {
        log::emit(&crate::events::pending_event(run_id, reason));
    }
    #[cfg(feature = "iceberg-rest")]
    let table_snapshots = snapshot.published;
    #[cfg(not(feature = "iceberg-rest"))]
    let table_snapshots = 0;
    if let Some(idle) = manifest.idle.as_mut() {
        idle.table_snapshots = table_snapshots;
        idle.events_published = events_published;
    }
    let _ = (
        &control,
        loaded,
        run_id,
        durable,
        &durable_through,
        &publish,
        raw_pending,
    );
}

#[cfg(test)]
#[path = "../tests/unit/object/idle_publication_tests.rs"]
mod idle_publication_tests;
