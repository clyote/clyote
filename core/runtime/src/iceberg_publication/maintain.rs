//! `clyote iceberg maintain`: expires the old snapshot references of the tables a destination publishes.
use super::catalog::{biglake_production, catalog_http, prepare_catalog_with};
use super::prerun::NO_CATALOG;
use super::table::{settings, stream_targets};
use super::{Carried, TIMEOUT};
use clyote_core::ValidatedConfiguration;
use clyote_core::execution::SecretPort;
use clyote_iceberg::contract::CatalogSettings;
use clyote_iceberg::publish::{MaintenanceOutcome, expirable_snapshots, expire_snapshots};
use clyote_iceberg::rest::CatalogHttpPort;

/// What `clyote iceberg maintain` did: one line per table, and the code of every table the catalog or
/// the table's state refused.
#[derive(Debug, Default)]
pub struct MaintenanceReport {
    pub lines: Vec<String>,
    pub refused: Vec<&'static str>,
}

/// Expires the old snapshot references of every table the destination publishes, keeping `main` and the
/// newest `retain` snapshots. It opens the catalog the way a run does, with the run's credential, and it
/// returns one line per table. A table with nothing to expire is reported and nothing is committed for it.
pub fn maintain_destination(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
    retain: usize,
) -> Result<MaintenanceReport, String> {
    let http = catalog_http(loaded, secrets)?;
    let check = || current_contract(loaded);
    over_tables(loaded, secrets, http, retain, false, Some(&check))
}

/// `maintain_destination` over the given transport. Production passes the hardened reqwest port.
pub fn maintain_destination_with<H>(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
    http: H,
    retain: usize,
) -> Result<MaintenanceReport, String>
where
    H: CatalogHttpPort + Send + 'static,
{
    over_tables(loaded, secrets, http, retain, false, None)
}

/// What [`maintain_destination`] would expire now, one line per table. It commits nothing.
pub fn plan_maintenance(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
    retain: usize,
) -> Result<MaintenanceReport, String> {
    let http = catalog_http(loaded, secrets)?;
    over_tables(loaded, secrets, http, retain, true, None)
}

/// The data of the pipeline is of this build's output contract: asked before a snapshot expires.
fn current_contract(loaded: &ValidatedConfiguration) -> Result<(), String> {
    use clyote_core::destinations::{
        ControlAccess, ControlOpenError, ControlRequest, OPERATION_UNSUPPORTED, open_control,
    };
    let mut secrets = crate::composition::LazySecrets::default();
    let request = ControlRequest {
        loaded,
        secrets: &mut secrets,
        configured_bucket: std::env::var(clyote_core::product::env::CONTROL_BUCKET).ok(),
        access: ControlAccess::ReadOnly,
    };
    let opened = open_control(request).map_err(|error| match error {
        ControlOpenError::Unsupported => OPERATION_UNSUPPORTED.to_owned(),
        ControlOpenError::Invalid(code) => code.to_owned(),
        ControlOpenError::Unavailable => "destination_connection_failed".to_owned(),
    })?;
    // A destination with no control store holds no data to judge.
    let Some(mut control) = opened else {
        return Ok(());
    };
    clyote_core::commit::check_current_contract(&mut control, &loaded.pipeline_id, TIMEOUT)
        .map_err(|failure| failure.safe_code().to_owned())
}

fn over_tables<H>(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
    http: H,
    retain: usize,
    plan: bool,
    before_expiry: Option<&dyn Fn() -> Result<(), String>>,
) -> Result<MaintenanceReport, String>
where
    H: CatalogHttpPort + Send + 'static,
{
    if !clyote_iceberg::declares_iceberg_table(&loaded.destination_bytes) {
        return Err("the destination does not declare table: iceberg".to_owned());
    }
    let settings = settings(loaded)?;
    let targets = stream_targets(loaded, &settings)?;
    let mut catalog: Carried = match (
        &settings.catalog,
        prepare_catalog_with(loaded, secrets, http)?,
    ) {
        (_, Some(catalog)) => catalog,
        (CatalogSettings::BigLake { uri, warehouse }, None) => biglake_production(uri, warehouse)?,
        (CatalogSettings::Rest { .. }, None) => return Err(NO_CATALOG.to_owned()),
    };
    let mut report = MaintenanceReport::default();
    // The check still to be made: once, before the first table that has something to expire.
    let mut unasked = before_expiry;
    // A refused table does not stop the run: the tables after it still get their expiry, and the
    // caller exits non-zero at the end for the refusals.
    for target in &targets {
        let look = plan || unasked.is_some();
        let mut outcome = if look {
            expirable_snapshots(
                &mut *catalog,
                &settings.namespace,
                &target.table,
                retain,
                TIMEOUT,
            )
        } else {
            expire_snapshots(
                &mut *catalog,
                &settings.namespace,
                &target.table,
                retain,
                TIMEOUT,
            )
        };
        if !plan
            && matches!(outcome, Ok(MaintenanceOutcome::Expirable { .. }))
            && let Some(check) = unasked.take()
        {
            check()?;
            outcome = expire_snapshots(
                &mut *catalog,
                &settings.namespace,
                &target.table,
                retain,
                TIMEOUT,
            );
        }
        report.lines.push(match &outcome {
            Ok(outcome) => maintenance_line(&target.table, outcome),
            Err(error) => format!("iceberg table {}: refused ({})", target.table, error.code()),
        });
        if let Err(error) = outcome {
            report.refused.push(error.code());
        }
    }
    Ok(report)
}

/// The line a table's expiry prints. It names the table and the number of references removed, no value.
pub(super) fn maintenance_line(table: &str, outcome: &MaintenanceOutcome) -> String {
    match outcome {
        MaintenanceOutcome::Unchanged => format!("iceberg table {table}: no snapshot to expire"),
        MaintenanceOutcome::NotPublished => {
            format!("iceberg table {table}: warning: not published yet, nothing to expire")
        }
        MaintenanceOutcome::Expirable { count } => {
            format!("iceberg table {table}: would expire {count} snapshot references")
        }
        MaintenanceOutcome::Expired { removed, .. } => {
            format!("iceberg table {table}: expired {removed} snapshot references")
        }
    }
}
