//! The local runtime: one run through the core's commit protocol, staging Avro or Parquet objects
//! with the configured format adapter into a directory. The control state and the objects share the
//! destination's directory, and the run path is the one the GCS runtime uses. After the commit the
//! readable folders follow, `<root>/data/<pipeline>/<table>/` for a destination without a `path`.
use std::path::PathBuf;
use std::time::Duration;

use clyote_core::commit::{RunFailure, RunManifest, TerminalStatus};
use clyote_core::destinations::{
    Access, DestinationRuntime, DestinationStore, DynCancellation, DynClock, DynHttp, DynSecrets,
    Prepared, RunInvocation, RunOutputs, RunResult, SecretSource, StoreAccess, StoreRefusal,
    StoreRequest,
};
use clyote_local::{LocalObjectStore, local_run_manifest_uri, valid_local_path};
use serde_json::Value;

use clyote_runtime::object::{events_prepare_run, publish_after_run_by, run_with_ports};

use crate::failure::{
    component::LOCAL as COMPONENT, noted, noted_code, noted_commit, refused, step,
};

/// The local destination runtime.
pub struct LocalRuntime;

/// The store of the directory, or the stable code of a run that could not open it.
fn open(path: &str) -> Result<LocalObjectStore, &'static str> {
    if !valid_local_path(path) {
        return Err("destination_invalid");
    }
    LocalObjectStore::new(PathBuf::from(path)).map_err(|_| "storage_failed")
}

/// The registered code of a destination document that is refused.
const CONFIG_INVALID: &str = "CLY-DESTINATION-CONFIG-INVALID";
/// The registered code of a destination check that is refused.
const CHECK_FAILED: &str = "CLY-DESTINATION-CHECK-FAILED";

impl DestinationRuntime for LocalRuntime {
    fn run(&self, invocation: RunInvocation<'_>, _prepared: Option<&Prepared>) -> RunResult {
        let RunInvocation {
            loaded,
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
            .expect("validated local destination");
        // The directory is the destination's data namespace, and it holds the control state too:
        // `control_bucket` never names another store for this type.
        let mut objects =
            open(&destination.bucket).map_err(|code| refused(COMPONENT, step::STORE_OPEN, code))?;
        let mut control = objects.clone();
        // A store that documents of other folders reach is kept for the first one that runs.
        if let Some(document) =
            clyote_core::destinations::destination_document(&loaded.destination_bytes)
        {
            clyote_local::claim_store(&document)
                .map_err(|code| refused(COMPONENT, step::STORE_OPEN, code))?;
        }
        // Landed files lie beside the readable tables, not in the control directory.
        if let Some(root) = clyote_runtime::flat_parts::data_root(loaded) {
            objects = objects.with_files_root(root);
        }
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
            clyote_core::commit::object_run_lease_policy(deadline_seconds)
                .map_err(noted_commit(COMPONENT, step::LEASE_POLICY))?,
        )
        .map_err(noted(COMPONENT, step::RUN))?;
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

    fn opens_store(&self) -> bool {
        true
    }

    fn open_store(
        &self,
        request: StoreRequest<'_>,
    ) -> Result<Option<DestinationStore>, StoreRefusal> {
        let root = PathBuf::from(request.bucket);
        let store = match request.access {
            StoreAccess::Create => LocalObjectStore::new(root.clone()),
            // Planning creates nothing: a directory that does not exist holds nothing yet.
            StoreAccess::ExistingOnly | StoreAccess::ReadOnly if !root.is_dir() => return Ok(None),
            StoreAccess::ExistingOnly | StoreAccess::ReadOnly => {
                LocalObjectStore::open_existing(root.clone())
            }
        }
        .map_err(|_| {
            StoreRefusal::Failed(noted_code(COMPONENT, step::OPEN_CLIENT, "storage_failed"))
        })?;
        Ok(Some(DestinationStore::new(store).in_directory(root)))
    }

    /// A repair of a local directory is a run that commits each window, and a `flat_parts`
    /// table's folder follows the commit pointer window by window.
    fn repair_support(
        &self,
        _loaded: &clyote_core::ValidatedConfiguration,
    ) -> Result<(), &'static str> {
        Ok(())
    }

    fn validate_document(&self, destination: &Value) -> Result<(), &'static str> {
        let path = destination["path"]
            .as_str()
            .ok_or("CLY-DESTINATION-CONFIG-INVALID")?;
        if !valid_local_path(path) {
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
        let path = destination["path"]
            .as_str()
            .ok_or_else(|| noted_code(COMPONENT, step::CHECK_CONFIG, CONFIG_INVALID))?;
        open(path)
            .map_err(|_| noted_code(COMPONENT, step::CHECK_CLIENT, CHECK_FAILED))?
            .check_writable(timeout)
            .map_err(|_| noted_code(COMPONENT, step::CHECK_WRITE, CHECK_FAILED))?;
        // The folders of the tables lie beside the store: the caller says which one, and why.
        let refused = clyote_core::destinations::destination_reason(
            clyote_local::LOCAL_DESTINATION_TYPE,
            destination,
            false,
        );
        match refused {
            Some(_) => Err(noted_code(COMPONENT, step::CHECK_WRITE, CHECK_FAILED)),
            None => Ok(Access::Reached),
        }
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        // The same gate as the CLI: the lines print for a succeeded run only.
        let lines = if manifest.status == TerminalStatus::Succeeded {
            std::iter::once(format!(
                "Run record: {}",
                local_run_manifest_uri(
                    &manifest.configuration.destination_bucket,
                    &manifest.pipeline_id,
                    &manifest.run_id,
                )
            ))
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
        RunOutputs {
            lines,
            json: Vec::new(),
        }
    }

    fn manifest_uri(
        &self,
        destination_path: &str,
        pipeline_id: &str,
        run_id: &str,
    ) -> Option<String> {
        Some(local_run_manifest_uri(
            destination_path,
            pipeline_id,
            run_id,
        ))
    }
}
