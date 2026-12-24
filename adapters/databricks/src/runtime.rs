//! The Databricks runtime: one run through the Databricks adapter. Its control state lives in the
//! configured control bucket; its staged files live in the destination's staging bucket.

use std::time::Duration;

use crate::{Config, DESTINATION_TYPE};
use clyote_core::commit::{CommitControlPort, RunFailure, RunManifest, TerminalStatus};
use clyote_core::destinations::signals;
use clyote_core::destinations::{
    Access, ControlAccess, DestinationRuntime, DynCancellation, DynClock, DynHttp, DynSecrets,
    Prepared, RunInvocation, RunOutputs, RunResult, SecretSource, declared_control,
};
use clyote_gcs::GcsObjectStore;
use clyote_gcs_client::GoogleStorageClient;
use serde_json::{Value, json};

/// The Databricks destination runtime.
pub struct DatabricksRuntime;

impl DestinationRuntime for DatabricksRuntime {
    /// The tables are renamed in place, on a table with column mapping.
    fn contract_migration(&self) -> clyote_core::destinations::ContractMigration {
        clyote_core::destinations::ContractMigration::Tables
    }

    fn rename_contract_columns(
        &self,
        request: clyote_core::destinations::ContractRenameRequest<'_>,
    ) -> Result<Vec<clyote_core::destinations::TableRename>, &'static str> {
        struct Never;
        impl clyote_core::execution::CancellationPort for Never {
            fn is_cancelled(&self) -> bool {
                false
            }
        }
        let config = request
            .loaded
            .external_destination
            .as_ref()
            .and_then(|destination| destination.as_any().downcast_ref::<Config>())
            .ok_or("destination_invalid")?;
        let mut secrets = DynSecrets(request.secrets);
        let (mut api, _) = crate::connect(config, &mut secrets, None, Duration::from_secs(10))
            .map_err(|error| error.code())?;
        crate::contract_migration::rename_contract_columns(
            &mut api,
            request.tables,
            request.renames,
            request.dry_run,
            std::time::Instant::now() + Duration::from_secs(600),
            &Never,
        )
    }

    /// Run state needs a control bucket: the commit pointer, intents, and receipts live there.
    fn control_bucket(&self, configured: Option<String>) -> Result<Option<String>, &'static str> {
        match configured {
            Some(bucket) if clyote_gcs::valid_gcs_bucket_name(&bucket) => Ok(Some(bucket)),
            Some(_) => Err("control_bucket_invalid"),
            None => Err("control_bucket_required"),
        }
    }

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
        signals::with_run_step(DESTINATION_TYPE, "stores_open", || {
            let staging = loaded
                .external_destination
                .as_ref()
                .and_then(|destination| destination.as_any().downcast_ref::<Config>())
                .map(|config| config.bucket.clone())
                .ok_or(RunFailure::Execution("destination_invalid"))?;
            // The control records lie in the configured bucket, or where the `control` block
            // says.
            let declared = declared_control(
                &loaded.pipeline_id,
                &loaded.destination_type,
                &loaded.destination_bytes,
                &mut *secrets,
                ControlAccess::CreateOrWrite,
            )
            .map_err(RunFailure::Execution)?;
            let mut control: Box<dyn CommitControlPort> = match declared {
                Some(declared) => declared.records,
                None => Box::new(GcsObjectStore::new(
                    control_bucket.to_owned(),
                    GoogleStorageClient::from_environment().map_err(RunFailure::Execution)?,
                )),
            };
            let mut data = GcsObjectStore::new(
                staging.clone(),
                GoogleStorageClient::from_environment().map_err(RunFailure::Execution)?,
            );
            let objects = GcsObjectStore::new(
                staging,
                GoogleStorageClient::from_environment().map_err(RunFailure::Execution)?,
            );
            crate::run_databricks(
                loaded,
                &mut control,
                objects,
                &mut data,
                run_id,
                attempt_id,
                owner,
                limits,
                deadline_seconds,
                &mut DynHttp(http),
                &mut DynSecrets(secrets),
                &mut DynClock(clock),
                &DynCancellation(cancellation),
            )
        })
    }

    fn validate_document(&self, document: &Value) -> Result<(), &'static str> {
        Config::parse(document).map(|_| ())
    }

    fn check(
        &self,
        document: &Value,
        secrets: SecretSource<'_>,
        timeout: Duration,
    ) -> Result<Access, &'static str> {
        let config = Config::parse(document)?;
        let mut backend = secrets()?;
        let (mut client, _) =
            crate::connect(&config, &mut DynSecrets(backend.as_mut()), None, timeout)
                .map_err(|error| error.code())?;
        client
            .check(timeout)
            .map(|()| Access::Reached)
            .map_err(|error| error.code())
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        // The same gates as the other destinations: lines print for a succeeded run, the JSON key always.
        let lines: Vec<String> = if manifest.status == TerminalStatus::Succeeded {
            manifest
                .external_outputs
                .iter()
                .map(|output| {
                    format!(
                        "Committed Databricks table {}.{}.{}",
                        output.target.project, output.target.dataset, output.target.table
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        let rows: Vec<Value> = manifest
            .external_outputs
            .iter()
            .map(|output| {
                json!({
                    "stream": output.stream,
                    "catalog": output.target.project,
                    "schema": output.target.dataset,
                    "table": output.target.table,
                    "records": output.records,
                })
            })
            .collect();
        RunOutputs {
            lines,
            json: vec![("databricks_outputs", Value::Array(rows))],
        }
    }
}
