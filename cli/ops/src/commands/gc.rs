//! The collection of `clyote ops clean`: find, and unless `--plan` remove, staged GCS or local objects of one pipeline that no
//! committed view or history references (parts of runs that failed or were superseded before
//! publishing them). With `--files` it also collects the pipeline's landed raw files that no
//! committed row references and that were last updated at least seven days ago.
#[cfg(feature = "gcs")]
use clyote_runtime::exit::{EXIT_FAILURE, EXIT_SUCCESS};
use clyote_runtime::exit::{EXIT_NOT_STARTED, Exit};
#[cfg(feature = "gcs")]
use std::time::Duration;
use std::{path::PathBuf, process::ExitCode};

use clyote_core::diagnostic_registry::with_hint;

/// The refusal of a `--files` collection whose committed rows name files that are not there.
#[cfg(any(feature = "gcs", feature = "local"))]
const FILES_NOT_UNDER_PATH: &str = "gc_files_not_under_path";

/// Says why no file was deleted; `folder` is where the files were looked for.
#[cfg(any(feature = "gcs", feature = "local"))]
fn say_files_unmatched(folder: &std::path::Path) {
    eprintln!(
        "{FILES_NOT_UNDER_PATH}: committed rows name files, and none of them is under {}. No file was deleted. Point the destination at the folder that holds those files, and check that raw_path did not change.",
        folder.display()
    );
}

/// What one collection is asked to do; `ops clean` gives the meaning of each value.
#[cfg_attr(not(any(feature = "gcs", feature = "local")), allow(dead_code))]
pub(super) struct GcArgs {
    pub(super) pipeline: Option<PathBuf>,
    pub(super) min_age_hours: u64,
    pub(super) timeout_seconds: u64,
    pub(super) max_objects: usize,
    pub(super) files: bool,
    /// Remove the objects found; without it they are only listed.
    pub(super) delete: bool,
    pub(super) json: bool,
}

const MAX_OBJECTS_LIMIT: usize = 5_000_000;

fn fail(json: bool, code: &str) -> Exit {
    refuse(json, serde_json::json!({ "code": code }))
}

/// Says the refusal `value`: its code and, when it has one, its message.
fn refuse(json: bool, value: serde_json::Value) -> Exit {
    let code = value["code"].as_str().unwrap_or_default();
    let mut plain = format!("Garbage collection failed: {code}");
    if let Some(message) = value["message"].as_str() {
        plain.push_str(&format!("\n{message}"));
    }
    // The diagnostic with its code is on stderr in both modes; with `--json` stdout also holds the
    // document.
    eprintln!("{}", clyote_runtime::view::failure_lines(code, plain));
    if json {
        clyote_runtime::outln!("{}", with_hint(value));
    }
    Exit::code(EXIT_NOT_STARTED)
}

pub(super) fn gc(args: GcArgs) -> ExitCode {
    checked_gc(args).unwrap_or_else(|exit| exit.0)
}

fn checked_gc(args: GcArgs) -> Result<ExitCode, Exit> {
    if !(1..=8760).contains(&args.min_age_hours)
        || !(1..=86_400).contains(&args.timeout_seconds)
        || !(1..=MAX_OBJECTS_LIMIT).contains(&args.max_objects)
    {
        return Err(fail(args.json, "gc_scope_invalid"));
    }
    gc_backend(args)
}

#[cfg(not(any(feature = "gcs", feature = "local")))]
fn gc_backend(args: GcArgs) -> Result<ExitCode, Exit> {
    Err(fail(args.json, "CLY-COMMAND-NOT-COMPILED"))
}

#[cfg(any(feature = "gcs", feature = "local"))]
fn gc_backend(args: GcArgs) -> Result<ExitCode, Exit> {
    let loaded = super::load_pipeline(args.pipeline.as_deref()).map_err(|failure| {
        refuse(
            args.json,
            clyote_runtime::load::operator_configuration_refusal(&failure),
        )
    })?;
    // Read before the collection, which takes the arguments; said after what it found.
    let left = stages_left(args.pipeline.as_deref());
    let files = args.files.then(|| files_note(args.pipeline.as_deref()));
    let collected = collect(args, &loaded)?;
    if let Some(left) = left {
        eprintln!("{left}");
    }
    if let Some(files) = files {
        eprintln!("{files}");
    }
    Ok(collected)
}

#[cfg(any(feature = "gcs", feature = "local"))]
fn collect(args: GcArgs, loaded: &clyote_core::ValidatedConfiguration) -> Result<ExitCode, Exit> {
    #[cfg(feature = "local")]
    if loaded.destination_type == clyote_local::LOCAL_DESTINATION_TYPE {
        return local::gc_local(&args, loaded);
    }
    gc_gcs(args, loaded)
}

/// Whether a collection of `--files` removes the landed files of the Pipeline at `pipeline`, or
/// only lists them: see [`clyote_core::transform::may_hold_stages`].
pub(super) fn removes_files(pipeline: Option<&std::path::Path>) -> bool {
    !clyote_core::transform::may_hold_stages(pipeline)
}

/// What a collection of `--files` says about the files it cannot tell are unused.
#[cfg(any(feature = "gcs", feature = "local"))]
fn files_note(pipeline: Option<&std::path::Path>) -> &'static str {
    if removes_files(pipeline) {
        "A landed file that only a table of another Pipeline names counts as unreferenced."
    } else {
        "Landed files are listed and never removed: this Pipeline has a stage, and a table of a stage may name a file that no extracted row names any more."
    }
}

/// The line that names the stages of the Pipeline at `pipeline` with a destination of their own:
/// the collection reaches the Pipeline's destination only. `None` without such a stage.
#[cfg(any(feature = "gcs", feature = "local"))]
fn stages_left(pipeline: Option<&std::path::Path>) -> Option<String> {
    use clyote_core::transform::{Tool, own_store, stages};
    let document = clyote_core::read_document_value(pipeline?, "pipeline").ok()?;
    let left: Vec<String> = Tool::ALL
        .into_iter()
        .flat_map(|tool| stages(&document, tool))
        .filter_map(|stage| Some(format!("{} ({})", stage.id, own_store(stage.value)?)))
        .collect();
    (!left.is_empty()).then(|| {
        format!(
            "Not cleaned: the destinations that stages name for themselves: {}.",
            left.join(", ")
        )
    })
}

#[cfg(all(feature = "local", not(feature = "gcs")))]
fn gc_gcs(args: GcArgs, loaded: &clyote_core::ValidatedConfiguration) -> Result<ExitCode, Exit> {
    Err(super::refuse_destination_type(
        args.json,
        &loaded.destination_type,
    ))
}

#[cfg(feature = "gcs")]
fn gc_gcs(args: GcArgs, loaded: &clyote_core::ValidatedConfiguration) -> Result<ExitCode, Exit> {
    if loaded.destination_type != clyote_gcs::GCS_DESTINATION_TYPE {
        return Err(super::refuse_destination_type(
            args.json,
            &loaded.destination_type,
        ));
    }
    let destination = loaded
        .plan
        .destination()
        .ok_or_else(|| fail(args.json, "CLY-CONFIGURATION-INVALID"))?;
    let (bucket, prefix) = (destination.bucket.clone(), destination.prefix.clone());
    if crate::cancellation::HistoryCancellation::install().is_err() {
        return Err(fail(args.json, "gc_unavailable"));
    }
    let client = clyote_runtime::composition::gcs_client().map_err(|code| fail(args.json, code))?;
    let declared = super::declared_control(loaded).map_err(|code| fail(args.json, code))?;
    let mut store = clyote_gcs::GcsObjectStore::new(bucket.clone(), client)
        .in_prefix(&prefix)
        .with_declared_control(declared);
    {
        // Collecting for a pipeline that is not under this prefix would find nothing to keep.
        let location = store.control_location();
        clyote_gcs::require_pipeline(
            &mut store,
            &location,
            &loaded.pipeline_id,
            Duration::from_secs(30),
        )
        .map_err(|missing| {
            eprintln!("{missing}");
            fail(args.json, missing.code())
        })?;
    }
    super::check_contract(&mut store, &loaded.pipeline_id).map_err(|code| fail(args.json, code))?;
    let options = clyote_gcs::StagingGcOptions {
        min_age: Duration::from_secs(args.min_age_hours * 3600),
        delete: args.delete,
        timeout: Duration::from_secs(args.timeout_seconds),
        max_listed_objects: args.max_objects,
        cancellation: Some(&crate::cancellation::HistoryCancellation),
    };
    let report = match store.collect_staging_garbage(
        &loaded.pipeline_id,
        &prefix,
        chrono::Utc::now(),
        &options,
    ) {
        Ok(report) => report,
        Err(error) => {
            if error == clyote_core::commit::CommitError::ConcurrentModification {
                eprintln!(
                    "the pipeline published or resumed a run while collection read its commit pointer; nothing was deleted. Run the command again."
                );
            }
            return Err(fail(
                args.json,
                clyote_runtime::exit::operator_commit_error(&error),
            ));
        }
    };
    let files = if args.files {
        Some(
            collect_files(&mut store, loaded, &prefix, &args)
                .map_err(|code| fail(args.json, code))?,
        )
    } else {
        None
    };
    let listed = |objects: &[clyote_core::commit::StagedListing]| {
        objects
            .iter()
            .map(|object| {
                serde_json::json!({
                    "path": object.path,
                    "generation": object.generation,
                    "updated_at": object.updated_at.to_rfc3339(),
                })
            })
            .collect::<Vec<_>>()
    };
    let stopped = report.stopped.map(|diagnostic| {
        clyote_runtime::exit::operator_commit_error(&clyote_core::commit::CommitError::HistoryRead(
            diagnostic,
        ))
    });
    if args.json {
        clyote_runtime::outln!(
            "{}",
            serde_json::json!({
                "bucket": bucket,
                "found": listed(&report.found),
                "deleted": listed(&report.deleted),
                "skipped": listed(&report.skipped),
                "failed": listed(&report.failed),
                "not_attempted": listed(&report.not_attempted),
                "stopped": stopped,
                "stopped_progress": report.stopped,
                "files": files.as_ref().map(|files| serde_json::json!({
                    "listed": files.report.listed,
                    "found": listed(&files.report.found),
                    "deleted": listed(&files.report.deleted),
                    "skipped": listed(&files.report.skipped),
                    "failed": listed(&files.report.failed),
                    "not_attempted": listed(&files.report.not_attempted),
                    "stopped": files.stopped,
                })),
            })
        );
    } else {
        for (label, objects) in [
            ("unreferenced", &report.found),
            ("deleted", &report.deleted),
            ("skipped", &report.skipped),
            ("failed", &report.failed),
            ("not attempted", &report.not_attempted),
        ] {
            for object in objects {
                clyote_runtime::outln!(
                    "{label} gs://{bucket}/{}#{}",
                    object.path,
                    object.generation
                );
            }
        }
        clyote_runtime::outln!(
            "{} unreferenced, {} deleted, {} skipped (gone or rewritten), {} failed.",
            report.found.len(),
            report.deleted.len(),
            report.skipped.len(),
            report.failed.len()
        );
        if let Some(code) = stopped {
            clyote_runtime::outln!(
                "Stopped before deleting {} objects: {code}. Run again to continue.",
                report.not_attempted.len()
            );
        }
        if let Some(files) = &files {
            for (label, objects) in [
                ("unreferenced file", &files.report.found),
                ("deleted file", &files.report.deleted),
                ("skipped file", &files.report.skipped),
                ("failed file", &files.report.failed),
                ("file not attempted", &files.report.not_attempted),
            ] {
                for object in objects {
                    clyote_runtime::outln!(
                        "{label} gs://{bucket}/{}#{}",
                        object.path,
                        object.generation
                    );
                }
            }
            clyote_runtime::outln!(
                "{} files listed, {} unreferenced, {} deleted, {} skipped (gone or rewritten), {} failed.",
                files.report.listed,
                files.report.found.len(),
                files.report.deleted.len(),
                files.report.skipped.len(),
                files.report.failed.len()
            );
            if let Some(code) = files.stopped.filter(|_| !files.report.unmatched) {
                clyote_runtime::outln!(
                    "Stopped before deleting {} files: {code}. Run again to continue.",
                    files.report.not_attempted.len()
                );
            }
        }
    }
    let files_failed = files
        .as_ref()
        .is_some_and(|files| !files.report.failed.is_empty() || files.stopped.is_some());
    if !report.failed.is_empty() || stopped.is_some() || files_failed {
        return Ok(ExitCode::from(EXIT_FAILURE));
    }
    Ok(ExitCode::from(EXIT_SUCCESS))
}

/// What the files collector did, with the reason class of an early stop.
#[cfg(feature = "gcs")]
struct FilesOutcome {
    report: clyote_gcs::files_gc::FilesGarbage,
    stopped: Option<&'static str>,
}

/// The `_clyote_file_path` values of one committed part; an unreadable part is an error.
#[cfg(feature = "gcs")]
fn file_paths(name: &str, bytes: &[u8]) -> Result<Vec<String>, ()> {
    clyote_formats::file_reference_values(name, bytes).map_err(|_| ())
}

#[cfg(feature = "gcs")]
fn collect_files(
    store: &mut clyote_gcs::GcsObjectStore,
    loaded: &clyote_core::ValidatedConfiguration,
    prefix: &str,
    args: &GcArgs,
) -> Result<FilesOutcome, &'static str> {
    let file_streams = loaded
        .file_raw_names()
        .into_iter()
        .map(|(key, dir)| clyote_gcs::flat_parts::FlatStream {
            key,
            dir,
            empty_part: None,
            home: None,
        })
        .collect::<Vec<_>>();
    if file_streams.is_empty() {
        return Err("files_not_configured");
    }
    let selected = loaded.raw_names().into_keys().collect::<Vec<_>>();
    let raw_path = clyote_runtime::flat_parts::landed_files_folder(store, loaded);
    let options = clyote_gcs::files_gc::FilesGcOptions {
        min_age: Duration::from_secs(args.min_age_hours * 3600),
        delete: args.delete && removes_files(args.pipeline.as_deref()),
        timeout: Duration::from_secs(args.timeout_seconds),
        max_listed_objects: args.max_objects,
        cancellation: Some(&crate::cancellation::HistoryCancellation),
        read_paths: &file_paths,
    };
    let target = clyote_gcs::files_gc::FilesTarget {
        pipeline_id: &loaded.pipeline_id,
        prefix,
        raw_path: &raw_path,
        file_streams: &file_streams,
        selected_keys: &selected,
    };
    use clyote_gcs::files_gc::FileGarbageCollection as _;
    let report = store
        .collect_file_garbage(target, chrono::Utc::now(), &options)
        .map_err(|error| clyote_runtime::exit::operator_commit_error(&error))?;
    let stopped = if report.unmatched {
        let below = match raw_path.strip_prefix('/') {
            Some(path) => path.to_owned(),
            None if clyote_core::raw_names::split_step(&raw_path).is_some() => {
                format!("data/{raw_path}")
            }
            None => format!("raw/{raw_path}"),
        };
        let folder = std::path::Path::new(prefix.trim_matches('/'))
            .join(below)
            .join("_files");
        say_files_unmatched(&folder);
        Some(FILES_NOT_UNDER_PATH)
    } else {
        report.stopped.map(|diagnostic| {
            clyote_runtime::exit::operator_commit_error(
                &clyote_core::commit::CommitError::HistoryRead(diagnostic),
            )
        })
    };
    Ok(FilesOutcome { report, stopped })
}

#[cfg(feature = "local")]
mod local;

#[cfg(all(test, any(feature = "gcs", feature = "local")))]
#[path = "../../tests/unit/commands/gc_stages_tests.rs"]
mod tests;
