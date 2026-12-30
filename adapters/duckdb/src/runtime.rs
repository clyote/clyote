//! The local DuckDB runtime: one run through the DuckDB adapter, with its control store in the
//! database file the destination document names.
use std::path::PathBuf;

use clyote_core::ValidatedConfiguration;
use clyote_core::commit::{RunFailure, RunManifest, TerminalStatus};
use clyote_core::destinations::{
    CommittedTables, DestinationRuntime, DestinationStore, DynCancellation, DynClock, DynHttp,
    DynSecrets, Prepared, RunInvocation, RunOutputs, RunResult, SecretSource, StoreAccess,
    StoreRefusal, StoreRequest,
};
use serde_json::{Value, json};

/// The local DuckDB destination runtime.
pub struct DuckDbRuntime;

impl DestinationRuntime for DuckDbRuntime {
    fn control_database_path(&self, loaded: &ValidatedConfiguration) -> Option<PathBuf> {
        crate::destination_config(loaded).map(|config| PathBuf::from(&config.path))
    }

    fn opens_store(&self) -> bool {
        true
    }

    /// The control store in the database file: a tool keeps its records in it, and its rows are
    /// written by runs of this runtime, which share the connection.
    fn open_store(
        &self,
        request: StoreRequest<'_>,
    ) -> Result<Option<DestinationStore>, StoreRefusal> {
        let invalid = StoreRefusal::Failed("destination_invalid");
        let document = clyote_core::destinations::destination_document(request.destination_bytes)
            .ok_or(invalid)?;
        // Only the file and the engine's limits are read here; the schemas of a stage's output
        // tables are no setting of the store.
        let path = document
            .get("path")
            .and_then(serde_json::Value::as_str)
            .filter(|path| crate::valid_local_database_path(path))
            .map(crate::folder::from_home)
            .ok_or(invalid)?;
        let resources = document
            .as_object()
            .and_then(|object| crate::Resources::parse(object).ok())
            .ok_or(invalid)?;
        let path = std::path::Path::new(path.as_ref());
        if request.access != StoreAccess::Create && !path.is_file() {
            return Ok(None);
        }
        let failed = |_: duckdb::Error| StoreRefusal::Failed("storage_failed");
        if request.access == StoreAccess::ReadOnly {
            // A command that only reads makes no control table: a database without one holds
            // nothing yet. The connection may be one that writes, held by another store of this
            // process, so the writes are refused here too.
            let store = crate::DuckDbControlStore::open_shared_to_read(path).map_err(failed)?;
            return Ok(store.map(DestinationStore::control_to_read));
        }
        let store = crate::DuckDbControlStore::open_shared(path, &resources).map_err(failed)?;
        Ok(Some(DestinationStore::control_only(store)))
    }

    fn table_name(&self, loaded: &ValidatedConfiguration, stream_key: &str) -> Option<String> {
        crate::destination_config(loaded).map(|config| config.table_name(stream_key))
    }

    fn reads_tables(&self) -> bool {
        true
    }

    fn is_database_file(&self) -> bool {
        true
    }

    fn tables_place(&self, loaded: &ValidatedConfiguration) -> Option<String> {
        crate::destination_config(loaded).map(|config| config.path.clone())
    }

    fn open_tables(
        &self,
        loaded: &ValidatedConfiguration,
        _secrets: SecretSource<'_>,
    ) -> Result<Option<Box<dyn CommittedTables>>, String> {
        let config = crate::destination_config(loaded)
            .ok_or("The DuckDB destination block is incomplete.")?;
        Ok(crate::read::Tables::open(&config.path, &config.resources)?
            .map(|tables| Box::new(tables) as Box<dyn CommittedTables>))
    }

    fn unreachable_reason(&self, destination: &Value) -> Option<String> {
        crate::read::unreachable(destination.get("path")?.as_str()?)
    }

    fn repair_support(&self, loaded: &ValidatedConfiguration) -> Result<(), &'static str> {
        crate::destination_config(loaded)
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
        let config = crate::destination_config(loaded)
            .ok_or("destination_invalid")?
            .for_stream(&clyote_core::destinations::repaired_stream(loaded));
        // An `append_deduped` stream merges each window by its key and its cursor, so what its
        // repair needs of the table is what `skip_existing` needs: the key as top-level columns.
        let dedup = if config.deduplicates() {
            clyote_core::commit::RepairDedup::SkipExisting
        } else {
            dedup
        };
        crate::apply::repair_columns_supported(&config.schema, dedup, cursor_field, primary_key)
    }

    fn repair_cursor_column(
        &self,
        loaded: &ValidatedConfiguration,
        cursor_field: &str,
    ) -> Option<clyote_core::destinations::RepairCursorColumn> {
        let config = crate::destination_config(loaded)?
            .for_stream(&clyote_core::destinations::repaired_stream(loaded));
        crate::apply::repair_cursor_column(&config.schema, cursor_field)
    }

    fn repair_table_counts(
        &self,
        request: clyote_core::destinations::RepairCountRequest<'_>,
    ) -> Result<Option<clyote_core::destinations::RepairTableCounts>, &'static str> {
        let config = crate::destination_config(request.loaded).ok_or("destination_invalid")?;
        let path = std::path::Path::new(&config.path);
        if !path.is_file() {
            return Ok(Some(Default::default()));
        }
        let store = crate::DuckDbControlStore::open_shared(path, &config.resources)
            .map_err(|_| "storage_failed")?;
        let connection = store.connection();
        let connection = connection.lock().map_err(|_| "storage_failed")?;
        crate::apply::repair_table_counts(
            &connection,
            &config.for_stream(request.stream),
            request.stream,
            request.cursor_field,
            request.from,
            request.to,
            request.key_only,
        )
        .map(Some)
        .map_err(|_| "storage_failed")
    }

    fn run(&self, invocation: RunInvocation<'_>, _prepared: Option<&Prepared>) -> RunResult {
        let RunInvocation {
            loaded,
            run_id,
            attempt_id,
            owner,
            limits,
            deadline_seconds,
            instance: invocation_instance,
            http,
            secrets,
            clock,
            cancellation,
            ..
        } = invocation;
        let config = crate::destination_config(loaded)
            .ok_or(RunFailure::Execution("destination_invalid"))?;
        let resources = duckdb_resources_with(invocation_instance, config);
        let mut control = crate::DuckDbControlStore::open_shared(&config.path, &resources)
            .map_err(|_| RunFailure::Execution("storage_failed"))?;
        crate::run_duckdb_with_ports(
            loaded,
            run_id,
            attempt_id,
            owner,
            limits,
            &mut control,
            &mut DynHttp(http),
            &mut DynSecrets(secrets),
            &mut DynClock(clock),
            &DynCancellation(cancellation),
            crate::duckdb_run_lease_policy(deadline_seconds)?,
        )
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        // The same gates as the CLI: lines print for a succeeded run, the JSON key always.
        let lines = if manifest.status == TerminalStatus::Succeeded {
            manifest
                .external_outputs
                .iter()
                // `target.dataset` holds the table prefix, which names no schema: every table is
                // in `main`, so its own name is what a query takes.
                .map(|output| {
                    format!(
                        "Committed DuckDB table: {}",
                        query_name(&output.target.table)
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
                    "table": output.target.table,
                    "records": output.records,
                })
            })
            .collect();
        RunOutputs {
            lines,
            json: vec![("duckdb_outputs", Value::Array(rows))],
        }
    }
}

/// `table` as a person writes it in a query: quoted where DuckDB would not read it bare, such as
/// a stream name with a hyphen or a prefix that starts with a digit.
fn query_name(table: &str) -> String {
    let bare = table.starts_with(|first: char| first.is_ascii_alphabetic() || first == '_')
        && table
            .chars()
            .all(|next| next.is_ascii_alphanumeric() || next == '_');
    if bare {
        table.to_owned()
    } else {
        crate::quote_identifier(table)
    }
}

/// The settings a DuckDB destination runs under: the document's own, with every unset one taken
/// from the instance profile when an instance limit is known. Runtime settings only; the
/// destination document and its identity are unchanged.
fn duckdb_resources_with(
    instance: Option<clyote_core::execution::InstanceLimits>,
    config: &crate::DestinationConfig,
) -> crate::Resources {
    match instance {
        Some(limits) => config.resources.with_instance_defaults(limits),
        None => config.resources.clone(),
    }
}

#[cfg(test)]
#[path = "../tests/unit/runtime/tests.rs"]
mod tests;
