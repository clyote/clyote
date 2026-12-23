//! `clyote repair --abandon`: end a repair. Its committed windows stay committed; its range no longer
//! blocks an overlapping repair.
use std::process::ExitCode;

use clyote_core::commit::{
    CommitError, RepairEntry, RepairStatus, abandon_repair_cleaning, read_pointer_snapshot,
    safe_commit_error, stream_label,
};
use clyote_runtime::exit::{EXIT_FAILURE, EXIT_RUN_FAILED, EXIT_SUCCESS};
use clyote_runtime::result::{Console, Process};
use serde_json::json;

use super::PipelineArgs;
use super::shared::{
    READ_TIMEOUT, open_refusal_detail, open_store, refuse, rfc, snapshot_pipeline,
};
use clyote_core::destinations::ControlAccess;

pub(crate) struct AbandonArgs {
    pub(super) target: PipelineArgs,
    /// The repair's ID, as `repair list` prints it.
    pub(super) id: String,
    /// Say what would end, and write nothing.
    pub(super) plan: bool,
    pub(super) json: bool,
}

pub(crate) fn run(args: AbandonArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}

fn execute(mut args: AbandonArgs, console: &mut dyn Console) -> u8 {
    let json = args.json;
    let given = args.target.pipeline.clone();
    let _snapshot = match snapshot_pipeline(&mut args.target.pipeline) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            console.err(&format!("clyote repair configuration: {error}"));
            return clyote_runtime::exit::EXIT_NOT_STARTED;
        }
    };
    let loaded = match crate::commands::load_selected_pipeline(args.target.pipeline.as_deref()) {
        Ok(loaded) => loaded,
        Err(failure) => {
            return clyote_runtime::result::start_failed(
                console,
                json,
                None,
                None,
                "configuration_invalid",
                Some(failure),
            );
        }
    };
    let Some(runtime) = clyote_core::destinations::runtime(&loaded.destination_type) else {
        return refuse(console, json, "destination_adapter_unavailable", "");
    };
    let access = if args.plan {
        ControlAccess::ReadOnly
    } else {
        ControlAccess::ReadWrite
    };
    let mut store = match open_store(&*runtime, &loaded, access) {
        Ok(store) => store,
        Err(code) => {
            let detail = open_refusal_detail(code, &loaded, given.as_deref());
            return refuse(console, json, code, &detail);
        }
    };
    // What the entry held when it was ended, for the report.
    let entry = read_pointer_snapshot(&mut store, &loaded.pipeline_id, READ_TIMEOUT)
        .ok()
        .flatten()
        .and_then(|pointer| pointer.repairs)
        .and_then(|repairs| repairs.entries.get(&args.id).cloned());
    if args.plan {
        return planned(console, json, entry.as_ref());
    }
    match abandon_repair_cleaning(&mut store, &loaded.pipeline_id, &args.id, READ_TIMEOUT) {
        Ok(abandoned) => {
            let Some(entry) = entry else {
                // The swap landed, so the entry existed; the report has only the ID.
                console.out(&format!("Abandoned repair {}.", args.id));
                return EXIT_SUCCESS;
            };
            if json {
                console.out(
                    &json!({
                        "repair_id": entry.id,
                        "previous_status": status(&entry),
                        "done_through": rfc(entry.done_through),
                        "windows_committed": entry.windows_committed,
                        "rows_written": entry.counts.rows_written,
                        "superseded_deleted": abandoned.superseded.deleted,
                        "orphan_parts_deleted": abandoned.orphans.deleted,
                        "cleanup_failed": abandoned.orphans.failed,
                        "run_id": null,
                    })
                    .to_string(),
                );
            } else {
                console.out(&format!(
                    "Abandoned repair {} ({}): {} windows committed, {} rows written. They stay in the view.",
                    entry.id,
                    stream_label(&entry.stream),
                    entry.windows_committed,
                    entry.counts.rows_written
                ));
                let deleted = abandoned.superseded.deleted + abandoned.orphans.deleted;
                if deleted > 0 || abandoned.orphans.failed > 0 {
                    console.out(&format!(
                        "Deleted {} superseded objects and {} staged parts of windows that never committed; {} could not be cleaned up.",
                        abandoned.superseded.deleted, abandoned.orphans.deleted, abandoned.orphans.failed
                    ));
                }
            }
            EXIT_SUCCESS
        }
        Err(error) => {
            let code = safe_commit_error(&error);
            if json {
                console.err(&json!({ "code": code }).to_string());
            } else {
                console.err(code);
            }
            match error {
                CommitError::RepairNotFound => EXIT_FAILURE,
                _ => EXIT_RUN_FAILED,
            }
        }
    }
}

fn status(entry: &RepairEntry) -> &'static str {
    match entry.status {
        RepairStatus::Open => "open",
        RepairStatus::Complete => "complete",
    }
}

/// `repair --abandon ID --plan`: the repair that would end, read and not touched.
fn planned(console: &mut dyn Console, json: bool, entry: Option<&RepairEntry>) -> u8 {
    let Some(entry) = entry else {
        let code = safe_commit_error(&CommitError::RepairNotFound);
        if json {
            console.err(&json!({ "code": code }).to_string());
        } else {
            console.err(code);
        }
        return EXIT_FAILURE;
    };
    if json {
        console.out(
            &json!({
                "plan": true,
                "repair_id": entry.id,
                "previous_status": status(entry),
                "done_through": rfc(entry.done_through),
                "windows_committed": entry.windows_committed,
                "rows_written": entry.counts.rows_written,
            })
            .to_string(),
        );
    } else {
        console.out(&format!(
            "Would end repair {} ({}, {}): {} windows committed, {} rows written. Nothing was \
             changed.",
            entry.id,
            stream_label(&entry.stream),
            status(entry),
            entry.windows_committed,
            entry.counts.rows_written
        ));
    }
    EXIT_SUCCESS
}
