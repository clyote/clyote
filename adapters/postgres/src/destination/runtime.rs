//! The PostgreSQL destination runtime: one run through the PostgreSQL adapter. The control state
//! lives in a table of the target schema, so there is no bucket and no local control database.
use clyote_core::ValidatedConfiguration;
use clyote_core::commit::{RunFailure, RunManifest, TerminalStatus};
use clyote_core::destinations::{
    CommittedTables, DestinationRuntime, DestinationStore, DynCancellation, DynClock, DynHttp,
    DynSecrets, Prepared, RepairCountRequest, RepairTableCounts, RunInvocation, RunOutputs,
    RunResult, SecretSource, StoreAccess, StoreRefusal, StoreRequest,
};
use serde_json::{Value, json};

/// The PostgreSQL destination runtime.
pub struct PostgresRuntime;

impl DestinationRuntime for PostgresRuntime {
    fn status_reads_bucket(&self) -> bool {
        false
    }

    fn opens_store(&self) -> bool {
        true
    }

    /// The control table in the target schema: a tool keeps its records in it, and its rows are
    /// written by runs of this runtime, each on a session of its own.
    fn open_store(
        &self,
        request: StoreRequest<'_>,
    ) -> Result<Option<DestinationStore>, StoreRefusal> {
        let invalid = StoreRefusal::Failed("destination_invalid");
        let document = clyote_core::destinations::destination_document(request.destination_bytes)
            .ok_or(invalid)?;
        // Only where the server is and who connects are read here: the tables of a stage are no
        // setting of the store, so the fields of the pipeline's output block take a default.
        let mut settings = document.as_object().cloned().ok_or(invalid)?;
        settings.retain(|key, _| super::config::SUPPORTED_FIELDS.contains(&key.as_str()));
        settings
            .entry("write_mode")
            .or_insert_with(|| json!("append"));
        settings
            .entry("schema")
            .or_insert_with(|| json!({"type": "object"}));
        let config =
            super::DestinationConfig::parse(&Value::Object(settings)).map_err(|_| invalid)?;
        let mut backend = (request.secrets)().map_err(StoreRefusal::Failed)?;
        let secret = clyote_core::execution::resolve_destination_secret(
            &mut DynSecrets(&mut *backend),
            &config.password_secret,
            None,
            std::time::Duration::from_secs(10),
        )
        .map_err(|_| StoreRefusal::Failed("secret_unavailable"))?;
        let failed = |error| {
            StoreRefusal::Failed(match error {
                super::OpenError::Connect => "destination_connection_failed",
                super::OpenError::ControlTable => "destination_control_unavailable",
            })
        };
        let store = match request.access {
            StoreAccess::Create => {
                Some(super::PgControlStore::connect(&config, &secret.value).map_err(failed)?)
            }
            StoreAccess::ExistingOnly => {
                super::PgControlStore::open_existing(&config, &secret.value).map_err(failed)?
            }
            StoreAccess::ReadOnly => {
                super::PgControlStore::open_to_read(&config, &secret.value).map_err(failed)?
            }
        };
        Ok(store.map(DestinationStore::control_only))
    }

    fn table_name(&self, loaded: &ValidatedConfiguration, stream_key: &str) -> Option<String> {
        super::destination_config(loaded)?
            .table_name(stream_key)
            .ok()
    }

    fn reads_tables(&self) -> bool {
        true
    }

    fn tables_place(&self, loaded: &ValidatedConfiguration) -> Option<String> {
        super::destination_config(loaded).map(place_of)
    }

    fn open_tables(
        &self,
        loaded: &ValidatedConfiguration,
        secrets: SecretSource<'_>,
    ) -> Result<Option<Box<dyn CommittedTables>>, String> {
        let config = super::destination_config(loaded)
            .ok_or("The PostgreSQL destination block is incomplete.")?;
        let unread = |code: &str| {
            format!("The password of the PostgreSQL destination could not be read ({code}).")
        };
        let mut backend = secrets().map_err(unread)?;
        let secret = clyote_core::execution::resolve_destination_secret(
            &mut DynSecrets(&mut *backend),
            &config.password_secret,
            None,
            std::time::Duration::from_secs(10),
        )
        .map_err(|_| unread("secret_unavailable"))?;
        Ok(super::reader::Reader::open(config, &secret.value)?
            .map(|reader| Box::new(reader) as Box<dyn CommittedTables>))
    }

    fn check_control_location(&self, settings: &Value) -> Result<(), (&'static str, &'static str)> {
        super::block_control::settings(settings).map(|_| ())
    }

    fn open_control_store(
        &self,
        request: StoreRequest<'_>,
    ) -> Result<Option<DestinationStore>, StoreRefusal> {
        super::block_control::open(request)
    }

    /// A repair commits each window in one transaction of the target schema, with the repair's
    /// progress in the commit pointer's control table.
    fn repair_support(&self, loaded: &ValidatedConfiguration) -> Result<(), &'static str> {
        super::destination_config(loaded)
            .ok_or("destination_invalid")?
            .repair_write_mode_supported()
    }

    fn repair_dedup_support(
        &self,
        loaded: &ValidatedConfiguration,
        dedup: clyote_core::commit::RepairDedup,
        cursor_field: &str,
        primary_key: &[Vec<String>],
    ) -> Result<(), &'static str> {
        super::destination_config(loaded)
            .ok_or("destination_invalid")?
            .for_stream(&clyote_core::destinations::repaired_stream(loaded))
            .repair_columns_supported(dedup, cursor_field, primary_key)
    }

    fn repair_cursor_column(
        &self,
        loaded: &ValidatedConfiguration,
        cursor_field: &str,
    ) -> Option<clyote_core::destinations::RepairCursorColumn> {
        super::destination_config(loaded)?
            .for_stream(&clyote_core::destinations::repaired_stream(loaded))
            .repair_cursor_column(cursor_field)
    }

    fn repair_table_counts(
        &self,
        request: RepairCountRequest<'_>,
    ) -> Result<Option<RepairTableCounts>, &'static str> {
        let config = super::destination_config(request.loaded).ok_or("destination_invalid")?;
        let secret = clyote_core::execution::resolve_destination_secret(
            &mut DynSecrets(&mut *request.secrets),
            &config.password_secret,
            None,
            std::time::Duration::from_secs(10),
        )
        .map_err(|_| "secret_unavailable")?;
        let Some(store) = super::PgControlStore::open_existing(config, &secret.value)
            .map_err(|_| "destination_connection_failed")?
        else {
            return Ok(Some(RepairTableCounts::default()));
        };
        store
            .repair_table_counts(
                &config.for_stream(request.stream),
                request.stream,
                request.cursor_field,
                request.from,
                request.to,
                request.key_only,
            )
            .map(Some)
    }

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
        if super::destination_config(loaded).is_none() {
            return Err(RunFailure::Execution("destination_invalid"));
        }
        super::run_postgres_with_ports(
            loaded,
            run_id,
            attempt_id,
            owner,
            limits,
            &mut DynHttp(http),
            &mut DynSecrets(secrets),
            &mut DynClock(clock),
            &DynCancellation(cancellation),
            super::postgres_run_lease_policy(deadline_seconds)?,
        )
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        // The same gates as the other table destinations: lines print for a succeeded run, the
        // JSON key always.
        let lines = if manifest.status == TerminalStatus::Succeeded {
            manifest
                .external_outputs
                .iter()
                .map(|output| {
                    format!(
                        "Committed PostgreSQL table: {}.{}",
                        output.target.dataset, output.target.table
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        let rows = manifest
            .external_outputs
            .iter()
            .map(|output| {
                json!({
                    "stream": output.stream,
                    "schema": output.target.dataset,
                    "table": output.target.table,
                    "records": output.records,
                })
            })
            .collect();
        RunOutputs {
            lines,
            json: vec![("postgres_outputs", Value::Array(rows))],
        }
    }
}

/// The server, database, schema and user a reader of `config` signs in to: two Pipelines or stages
/// share a connection only when all of them are the same.
fn place_of(config: &super::DestinationConfig) -> String {
    json!([
        config.host,
        config.port,
        config.database,
        config.target_schema,
        config.username,
        format!("{:?}", config.ssl_mode),
    ])
    .to_string()
}

#[cfg(test)]
#[path = "../../tests/unit/destination/runtime_tests.rs"]
mod tests;
