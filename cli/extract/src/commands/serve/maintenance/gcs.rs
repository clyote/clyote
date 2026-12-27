//! The maintenance pass over a GCS destination: the staging collector, the run index collector,
//! for `layout: flat_parts` the published files outside the current list, and, when a selected
//! stream declares a `files` block, the landed files no committed row references (never younger
//! than seven days). A Pipeline with a stage keeps every landed file.
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use clyote_core::maintenance::MaintenanceConfig;
use clyote_gcs::files_gc::FilesTarget;
use clyote_gcs::flat_parts::{FlatPartsTarget, FlatStream, declares_flat_parts};
use clyote_gcs::maintenance::{
    CollectorResult, MaintenanceFiles, MaintenanceOptions, MaintenanceTarget, run_maintenance,
};
use clyote_gcs_client::GoogleStorageClient;

use super::{MaintenancePass, PassSummary};
use crate::commands::telemetry::CollectorSummary;

/// The most objects one listing of a pass may hold; a pipeline with more fails that collector
/// before any deletion, and the operator runs `clyote ops clean --max-objects` instead.
const MAX_LISTED_OBJECTS: usize = 200_000;

/// What the pass works on, read once from the loaded configuration.
pub(in crate::commands::serve) struct GcsMaintenance {
    bucket: String,
    prefix: String,
    pipeline_id: String,
    /// The destination document, whose `control` block may keep the records elsewhere.
    destination: Vec<u8>,
    destination_type: String,
    raw_path: String,
    /// Where the landed files lie: the destination's `path`, else `raw_path`.
    files_base: String,
    /// The published streams, when the destination declares `layout: flat_parts`.
    flat_streams: Option<Vec<FlatStream>>,
    /// The streams that land files, and every selected stream key; `None` without a `files` block.
    file_streams: Option<(Vec<FlatStream>, Vec<String>)>,
}

/// The object names the file columns of one committed part reference; an unreadable part is an error.
fn file_paths(name: &str, bytes: &[u8]) -> Result<Vec<String>, ()> {
    clyote_formats::file_reference_values(name, bytes).map_err(|_| ())
}

impl GcsMaintenance {
    /// The pass for the loaded pipeline, read from the file `pipeline`, or `None` when its
    /// destination is not GCS.
    pub(in crate::commands::serve) fn for_loaded(
        loaded: &clyote_core::ValidatedConfiguration,
        pipeline: Option<&std::path::Path>,
    ) -> Option<Self> {
        let destination = loaded
            .plan
            .destination()
            .filter(|_| loaded.destination_type == clyote_gcs::GCS_DESTINATION_TYPE)?;
        let mut file_streams = loaded.file_raw_names();
        // A table of a stage may name a file that no extracted row names any more.
        if clyote_core::transform::may_hold_stages(pipeline) {
            file_streams.clear();
        }
        let flat = clyote_core::destinations::destination_document(&loaded.destination_bytes)
            .is_some_and(|document| declares_flat_parts(&document));
        let flat_streams = if flat {
            Some(
                clyote_runtime::flat_parts::selected_streams(loaded)
                    .map_err(|_| ())
                    .ok()?,
            )
        } else {
            None
        };
        Some(Self {
            bucket: destination.bucket.clone(),
            prefix: destination.prefix.clone(),
            pipeline_id: loaded.pipeline_id.clone(),
            destination: loaded.destination_bytes.clone(),
            destination_type: loaded.destination_type.clone(),
            raw_path: loaded.raw_path(),
            files_base: loaded.files_base(),
            flat_streams,
            file_streams: (!file_streams.is_empty()).then(|| {
                (
                    file_streams
                        .into_iter()
                        .map(|(key, dir)| FlatStream {
                            key,
                            dir,
                            empty_part: None,
                            home: None,
                        })
                        .collect(),
                    loaded.raw_names().into_keys().collect(),
                )
            }),
        })
    }
}

/// One collector of the report in the closed names the event and the instruments carry.
fn collector_summary(result: &CollectorResult) -> CollectorSummary {
    CollectorSummary {
        collector: result.collector.as_str(),
        outcome: result.outcome.as_str(),
        reason: result.reason.map(|reason| reason.as_str()),
        listed: result.listed,
        deleted: result.deleted,
        began_after: result.timing.started,
        elapsed: result.timing.elapsed,
    }
}

/// The shutdown flag of the service as the collectors' cancellation signal.
struct Stopping<'a>(&'a AtomicBool);

impl clyote_core::execution::CancellationPort for Stopping<'_> {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

impl MaintenancePass for GcsMaintenance {
    fn run(&self, config: &MaintenanceConfig, stopping: &AtomicBool) -> PassSummary {
        let started = Instant::now();
        // Clients are built per pass: construction is lazy and a pass is an hour apart.
        let declared = match clyote_core::destinations::declared_control(
            &self.pipeline_id,
            &self.destination_type,
            &self.destination,
            &mut clyote_runtime::composition::LazySecrets::default(),
            clyote_core::destinations::ControlAccess::ReadWrite,
        ) {
            Ok(declared) => declared,
            Err(code) => {
                eprintln!("maintenance: the control location did not open ({code})");
                return PassSummary {
                    listed: 0,
                    deleted: 0,
                    deleted_bytes: 0,
                    errors: 1,
                    stopped: false,
                    duration: started.elapsed(),
                    collectors: Vec::new(),
                };
            }
        };
        let mut control =
            clyote_gcs::GcsObjectStore::new(self.bucket.clone(), GoogleStorageClient::default())
                .in_prefix(&self.prefix)
                .with_declared_control(declared);
        let mut data =
            clyote_gcs::GcsObjectStore::new(self.bucket.clone(), GoogleStorageClient::default());
        let target = MaintenanceTarget {
            pipeline_id: &self.pipeline_id,
            prefix: &self.prefix,
            flat_parts: self.flat_streams.as_deref().map(|streams| FlatPartsTarget {
                pipeline_id: &self.pipeline_id,
                prefix: &self.prefix,
                raw_path: &self.raw_path,
                streams,
            }),
            files: self
                .file_streams
                .as_ref()
                .map(|(file_streams, selected_keys)| MaintenanceFiles {
                    target: FilesTarget {
                        pipeline_id: &self.pipeline_id,
                        prefix: &self.prefix,
                        raw_path: &self.files_base,
                        file_streams,
                        selected_keys,
                    },
                    read_paths: &file_paths,
                }),
        };
        let signal = Stopping(stopping);
        let report = run_maintenance(
            &mut control,
            &mut data,
            target,
            &MaintenanceOptions {
                min_age: config.min_age,
                budget: config.time_budget,
                max_listed_objects: MAX_LISTED_OBJECTS,
                cancellation: Some(&signal),
            },
            chrono::Utc::now(),
        );
        PassSummary {
            listed: report.listed(),
            deleted: report.deleted(),
            deleted_bytes: report.deleted_bytes(),
            errors: report.errors(),
            stopped: report.stopped,
            duration: started.elapsed(),
            collectors: report.results.iter().map(collector_summary).collect(),
        }
    }
}
