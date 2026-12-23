//! `clyote list repairs`: the open and complete repairs of a pipeline, with their progress.
use std::process::ExitCode;

use clyote_core::commit::{
    CommitPointer, RepairEntry, RepairStatus, read_pointer_snapshot, safe_commit_error,
    stream_label,
};
use clyote_runtime::exit::EXIT_SUCCESS;
use clyote_runtime::result::{Console, Process};
use clyote_runtime::table;
use serde_json::{Value, json};

use super::PipelineArgs;
use super::shared::{
    PIPELINE_NOT_FOUND, READ_TIMEOUT, never_ran_detail, open_refusal_detail, open_store, refuse,
    rfc, snapshot_pipeline,
};
use clyote_core::destinations::ControlAccess;

#[derive(clap::Args)]
pub(crate) struct ListArgs {
    #[command(flatten)]
    target: PipelineArgs,
    /// Print the repairs as JSON.
    #[arg(long)]
    json: bool,
}

impl ListArgs {
    /// The `--pipeline` of the command, for the `[NAME]` argument to settle.
    pub(crate) fn pipeline_mut(&mut self) -> &mut Option<std::path::PathBuf> {
        &mut self.target.pipeline
    }
}

pub(crate) fn run(args: ListArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}

fn execute(mut args: ListArgs, console: &mut dyn Console) -> u8 {
    let json = args.json;
    let given = args.target.pipeline.clone();
    let _snapshot = match snapshot_pipeline(&mut args.target.pipeline) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            console.err(&format!("clyote list repairs configuration: {error}"));
            return clyote_runtime::exit::EXIT_NOT_STARTED;
        }
    };
    // Offline: listing reads the commit pointer and the compiled plan, never the source.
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
    let mut store = match open_store(&*runtime, &loaded, ControlAccess::ReadOnly) {
        Ok(store) => store,
        Err(code) => {
            let detail = open_refusal_detail(code, &loaded, given.as_deref());
            return refuse(console, json, code, &detail);
        }
    };
    let pointer = match read_pointer_snapshot(&mut store, &loaded.pipeline_id, READ_TIMEOUT) {
        Ok(Some(pointer)) => pointer,
        Ok(None) => {
            let detail = never_ran_detail(&loaded.pipeline_id, given.as_deref());
            return refuse(console, json, PIPELINE_NOT_FOUND, &detail);
        }
        Err(error) => return refuse(console, json, safe_commit_error(&error), ""),
    };
    let entries: Vec<&RepairEntry> = pointer
        .repairs
        .as_ref()
        .map(|repairs| repairs.entries.values().collect())
        .unwrap_or_default();
    let active = pointer.active_repair().map(|entry| entry.id.clone());
    let windows_total = |entry: &RepairEntry| {
        loaded
            .plan
            .repair_window_count(&entry.stream, entry.from, entry.to, &entry.last_step)
    };
    if json {
        console.out(
            &list_value(
                &loaded.pipeline_id,
                &pointer,
                &entries,
                active.as_deref(),
                &windows_total,
            )
            .to_string(),
        );
    } else {
        let lines = if table::at_terminal() {
            table_lines
        } else {
            list_lines
        };
        for line in lines(
            &loaded.pipeline_id,
            &entries,
            active.as_deref(),
            &windows_total,
        ) {
            console.out(&line);
        }
    }
    EXIT_SUCCESS
}

fn status_text(status: RepairStatus) -> &'static str {
    match status {
        RepairStatus::Open => "open",
        RepairStatus::Complete => "complete",
    }
}

fn list_value(
    pipeline_id: &str,
    _pointer: &CommitPointer,
    entries: &[&RepairEntry],
    active: Option<&str>,
    windows_total: &dyn Fn(&RepairEntry) -> Option<u64>,
) -> Value {
    let repairs = entries
        .iter()
        .map(|entry| {
            // The fields of the state contract's entry, less what only the claim reads.
            let mut item = serde_json::to_value(entry).unwrap_or(Value::Null);
            if let Some(object) = item.as_object_mut() {
                object.remove("key");
                object.remove("live_cursor_at_creation");
                object.insert("stream".to_owned(), json!(stream_label(&entry.stream)));
                object.insert("windows_total".to_owned(), json!(windows_total(entry)));
                object.insert(
                    "active".to_owned(),
                    json!(active == Some(entry.id.as_str())),
                );
            }
            item
        })
        .collect::<Vec<_>>();
    json!({
        "pipeline_id": pipeline_id,
        "active_repair_id": active,
        "repairs": repairs,
    })
}

fn list_lines(
    pipeline_id: &str,
    entries: &[&RepairEntry],
    active: Option<&str>,
    windows_total: &dyn Fn(&RepairEntry) -> Option<u64>,
) -> Vec<String> {
    let mut lines = vec![heading(pipeline_id, entries.len(), active)];
    for entry in entries {
        let total = windows_total(entry).map_or_else(|| "?".to_owned(), |total| total.to_string());
        lines.push(format!(
            "  {}  {}  {}  {} to {}  done through {}  windows {} of {} (step {})  rows written {}",
            entry.id,
            stream_label(&entry.stream),
            status_text(entry.status),
            rfc(entry.from),
            rfc(entry.to),
            rfc(entry.done_through),
            entry.windows_committed,
            total,
            entry.last_step,
            entry.counts.rows_written,
        ));
    }
    lines
}

fn heading(pipeline_id: &str, count: usize, active: Option<&str>) -> String {
    match active {
        Some(id) => format!("Repairs of {pipeline_id}: {count} (running now: {id})"),
        None => format!("Repairs of {pipeline_id}: {count}"),
    }
}

/// [`list_lines`] as a person reads it at a terminal: the same facts in aligned columns.
pub(super) fn table_lines(
    pipeline_id: &str,
    entries: &[&RepairEntry],
    active: Option<&str>,
    windows_total: &dyn Fn(&RepairEntry) -> Option<u64>,
) -> Vec<String> {
    let mut lines = vec![heading(pipeline_id, entries.len(), active)];
    if entries.is_empty() {
        return lines;
    }
    let rows = entries
        .iter()
        .map(|entry| {
            let total =
                windows_total(entry).map_or_else(|| "?".to_owned(), |total| total.to_string());
            vec![
                entry.id.clone(),
                stream_label(&entry.stream),
                status_text(entry.status).to_owned(),
                rfc(entry.from),
                rfc(entry.to),
                rfc(entry.done_through),
                format!("{} of {total}", entry.windows_committed),
                entry.last_step.clone(),
                entry.counts.rows_written.to_string(),
            ]
        })
        .collect();
    lines.extend(table::listing(
        &[
            "ID",
            "STREAM",
            "STATUS",
            "FROM",
            "TO",
            "DONE THROUGH",
            "WINDOWS",
            "STEP",
            "ROWS WRITTEN",
        ],
        rows,
        true,
    ));
    lines
}
