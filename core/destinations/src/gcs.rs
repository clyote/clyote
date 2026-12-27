//! The GCS runtime: one run through the core's commit protocol, staging Avro or Parquet objects
//! with the configured format adapter. Its control state lives in the control bucket the caller
//! selects, and its Iceberg snapshot is published after the commit when the build has Iceberg.
use std::time::Duration;

use clyote_core::commit::{RunFailure, RunManifest, TerminalStatus};
use clyote_core::destinations::{
    Access, ControlAccess, DestinationRuntime, DestinationStore, DynCancellation, DynClock,
    DynHttp, DynSecrets, Prepared, RunInvocation, RunOutputs, RunResult, SecretSource,
    StoreRefusal, StoreRequest, declared_control, declared_control_for_store,
    declared_record_location,
};
use serde_json::Value;

use clyote_runtime::object::{events_prepare_run, publish_after_run_by, run_with_ports};

/// The longest the check of a declared control location may take before the run starts.
const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);

/// The GCS destination runtime.
pub struct GcsRuntime;

impl DestinationRuntime for GcsRuntime {
    fn run(&self, invocation: RunInvocation<'_>, _prepared: Option<&Prepared>) -> RunResult {
        let RunInvocation {
            loaded,
            control_bucket,
            run_id,
            attempt_id,
            owner,
            limits,
            deadline_seconds,
            http,
            secrets,
            clock,
            cancellation,
            ..
        } = invocation;
        let destination = loaded
            .plan
            .destination()
            .expect("validated GCS destination");
        let mut objects = clyote_gcs::GcsObjectStore::new(
            destination.bucket.clone(),
            clyote_runtime::composition::gcs_client().map_err(RunFailure::Execution)?,
        )
        // Parts written at once (`write_parallelism`) each take a client of their own.
        .with_writers(|| clyote_runtime::composition::gcs_client().ok());
        // Raw files land through the same bucket and prefix, one storage client per worker.
        if loaded.plan.lands_files() {
            objects = objects.with_file_sinks(std::sync::Arc::new(clyote_gcs::GcsFileSinks::new(
                destination.bucket.clone(),
                &destination.prefix,
                run_id,
                clyote_runtime::composition::gcs_client,
            )));
        }
        // The control records lie under the destination prefix's hidden root, or where the
        // `control` block says.
        let declared = declared_control(
            &loaded.pipeline_id,
            &loaded.destination_type,
            &loaded.destination_bytes,
            &mut *secrets,
            ControlAccess::CreateOrWrite,
        )
        .map_err(RunFailure::Execution)?;
        let mut control = clyote_gcs::GcsObjectStore::new(
            control_bucket.to_owned(),
            clyote_runtime::composition::gcs_client().map_err(RunFailure::Execution)?,
        )
        .in_prefix(&destination.prefix)
        .with_declared_control(declared);
        control.refuse_moved_control(&loaded.pipeline_id, CONTROL_TIMEOUT)?;
        clyote_gcs::remember_destination_prefix(&loaded.pipeline_id, &destination.prefix);
        // The events baseline is recorded before the commit, so a run whose publication does not
        // happen is still covered by the next successful one. Refused before any commit if it fails.
        #[allow(clippy::let_unit_value)]
        let events_before =
            events_prepare_run(&mut control, &loaded.pipeline_id, &loaded.destination_bytes)
                .map_err(RunFailure::Execution)?;
        let tables = clyote_runtime::budget::AfterRunBudget::within(
            std::time::Duration::from_secs(deadline_seconds),
        );
        let mut manifest = run_with_ports(
            loaded,
            run_id,
            attempt_id,
            owner,
            limits,
            objects,
            &mut control,
            &mut DynHttp(http),
            &mut DynSecrets(secrets),
            &mut DynClock(clock),
            &DynCancellation(cancellation),
            clyote_core::commit::object_run_lease_policy(deadline_seconds)?,
        )?;
        publish_after_run_by(
            &mut control,
            loaded,
            &mut manifest.0,
            run_id,
            events_before,
            tables,
        );
        Ok(manifest)
    }

    fn remember_prefix(&self, pipeline_id: &str, prefix: &str) {
        clyote_gcs::remember_destination_prefix(pipeline_id, prefix);
    }

    fn opens_store(&self) -> bool {
        true
    }

    fn open_store(
        &self,
        request: StoreRequest<'_>,
    ) -> Result<Option<DestinationStore>, StoreRefusal> {
        let client = clyote_runtime::composition::gcs_client().map_err(StoreRefusal::Failed)?;
        let declared = declared_control_for_store(
            clyote_gcs::GCS_DESTINATION_TYPE,
            request.destination_bytes,
            request.secrets,
            request.access,
        )
        .map_err(StoreRefusal::Failed)?;
        Ok(Some(DestinationStore::new(
            clyote_gcs::GcsObjectStore::new(request.bucket.to_owned(), client)
                .in_prefix(request.prefix)
                .with_declared_control(declared),
        )))
    }

    /// A repair commits each window through the commit pointer, as a live checkpoint does, and a
    /// `flat_parts` stream's raw folder then follows the pointer window by window.
    fn repair_support(
        &self,
        _loaded: &clyote_core::ValidatedConfiguration,
    ) -> Result<(), &'static str> {
        Ok(())
    }

    fn validate_document(&self, destination: &Value) -> Result<(), &'static str> {
        let bucket = destination["bucket"]
            .as_str()
            .ok_or("CLY-DESTINATION-CONFIG-INVALID")?;
        if !clyote_gcs::valid_gcs_bucket_name(bucket) {
            return Err("CLY-DESTINATION-CONFIG-INVALID");
        }
        jsonschema::validator_for(&destination["schema"])
            .map_err(|_| "CLY-DESTINATION-CONFIG-INVALID")?;
        Ok(())
    }

    fn check(
        &self,
        destination: &Value,
        _secrets: SecretSource<'_>,
        timeout: Duration,
    ) -> Result<Access, &'static str> {
        let bucket = destination["bucket"]
            .as_str()
            .ok_or("CLY-DESTINATION-CONFIG-INVALID")?;
        // The client a run uses, so that the check reaches the same endpoint and identity: with
        // `CLYOTE_GCS_LOOPBACK_ENDPOINT` set (test only) it is the loopback one, and the real
        // endpoint is never a fallback.
        let client = clyote_runtime::composition::gcs_client()
            .map_err(|_| "CLY-DESTINATION-CHECK-FAILED")?;
        let mut store = clyote_gcs::GcsObjectStore::new(bucket.to_owned(), client);
        store
            .check_write_access(timeout)
            .map(|()| Access::Reached)
            .map_err(|_| "CLY-DESTINATION-CHECK-FAILED")
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        // The same gate as the CLI: the lines print for a succeeded run only.
        let lines = if manifest.status == TerminalStatus::Succeeded {
            std::iter::once(match declared_record_location(&manifest.pipeline_id) {
                Some(location) => format!("Run record: in the control location {location}"),
                None => format!(
                    "Run record: {}",
                    object_manifest_uri(
                        &manifest.configuration.destination_bucket,
                        &manifest.pipeline_id,
                        &manifest.run_id,
                    )
                ),
            })
            .chain(
                manifest
                    .outputs
                    .iter()
                    .map(|output| format!("Committed output: {}", output.uri)),
            )
            .collect()
        } else {
            Vec::new()
        };
        // The manifest key comes from `manifest_uri`, so the JSON adds no key of its own.
        RunOutputs {
            lines,
            json: Vec::new(),
        }
    }

    fn manifest_uri(
        &self,
        destination_bucket: &str,
        pipeline_id: &str,
        run_id: &str,
    ) -> Option<String> {
        // A declared control location holds the run records: there is none beside the data.
        declared_record_location(pipeline_id)
            .is_none()
            .then(|| object_manifest_uri(destination_bucket, pipeline_id, run_id))
    }
}

/// The URI of a run's manifest object in a GCS bucket. The URI is a plain projection, so `status`
/// reports it without any SDK.
fn object_manifest_uri(bucket: &str, pipeline: &str, run: &str) -> String {
    clyote_gcs::gcs_run_manifest_uri(
        bucket,
        &clyote_gcs::destination_prefix_of(pipeline),
        pipeline,
        run,
    )
}
