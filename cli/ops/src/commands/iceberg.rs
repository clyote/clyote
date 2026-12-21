//! `clyote ops iceberg`: expires the old snapshot references of the Iceberg tables a destination
//! publishes. It opens the catalog and reads the credential the way `clyote run` does, through
//! `iceberg_publication::maintain_destination`, so the maintenance commit uses the run's own catalog.
use std::path::PathBuf;
use std::process::ExitCode;

#[cfg(feature = "iceberg-rest")]
use clyote_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};

#[derive(clap::Args)]
#[cfg_attr(not(feature = "iceberg-rest"), allow(dead_code))]
pub(crate) struct IcebergArgs {
    /// Pipeline document; it names its source and destination.
    #[arg(long)]
    pipeline: Option<PathBuf>,
    /// Newest snapshots kept, by sequence number. Every ref's snapshot (`main`, other branches,
    /// tags) is kept as well. `main` counts among the newest when it is one of them. At least 1.
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..))]
    retain_snapshots: u32,
}

#[cfg(not(feature = "iceberg-rest"))]
pub(crate) fn iceberg(_args: IcebergArgs, json: bool) -> ExitCode {
    clyote_runtime::exit::command_not_compiled(
        clyote_core::product::binary::CLI,
        "ops iceberg",
        "iceberg",
        json,
    )
}

#[cfg(feature = "iceberg-rest")]
pub(crate) fn iceberg(args: IcebergArgs, _json: bool) -> ExitCode {
    let loaded = match super::load_pipeline(args.pipeline.as_deref()) {
        Ok(loaded) => loaded,
        Err(failure) => {
            eprintln!("The configuration of `ops iceberg` is invalid.");
            eprint!("{}", failure.stderr_text());
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let mut secrets = match clyote_runtime::composition::secrets() {
        Ok(secrets) => secrets,
        Err(_) => {
            eprintln!("`ops iceberg` could not open its secret store.");
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    match clyote_runtime::iceberg_publication::maintain_destination(
        &loaded,
        &mut secrets,
        args.retain_snapshots as usize,
    ) {
        Ok(report) => {
            for line in &report.lines {
                println!("{line}");
            }
            let mut codes = report.refused;
            codes.sort_unstable();
            codes.dedup();
            if codes.is_empty() {
                ExitCode::from(EXIT_SUCCESS)
            } else {
                eprintln!("iceberg maintenance failed ({})", codes.join(", "));
                ExitCode::from(EXIT_FAILURE)
            }
        }
        Err(reason) => {
            eprintln!("iceberg maintenance failed ({reason})");
            ExitCode::from(EXIT_FAILURE)
        }
    }
}
