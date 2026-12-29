//! `clyote ops expire snapshots`: expires the old snapshot references of the Iceberg tables a destination
//! publishes. It opens the catalog and reads the credential the way `clyote run` does, through
//! `iceberg_publication::maintain_destination`, so the maintenance commit uses the run's own catalog.
use std::path::PathBuf;
use std::process::ExitCode;

use clyote_runtime::pipeline_arg::PipelineName;

#[cfg(feature = "iceberg-rest")]
use clyote_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};

#[derive(clap::Args)]
#[cfg_attr(not(feature = "iceberg-rest"), allow(dead_code))]
pub(crate) struct IcebergArgs {
    #[command(flatten)]
    name: PipelineName,
    /// Pipeline document; it names its source and destination.
    #[arg(long, hide = true)]
    pipeline: Option<PathBuf>,
    /// Newest snapshots kept, by sequence number. Every ref's snapshot (`main`, other branches,
    /// tags) is kept as well. `main` counts among the newest when it is one of them. At least 1.
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..))]
    retain_snapshots: u32,
    /// Say how many snapshots of each table would expire, and write nothing.
    #[arg(long)]
    plan: bool,
    /// Expire without asking. Needed without a terminal.
    #[arg(long, conflicts_with = "plan")]
    yes: bool,
}

#[cfg(not(feature = "iceberg-rest"))]
pub(crate) fn iceberg(_args: IcebergArgs, json: bool) -> ExitCode {
    clyote_runtime::exit::command_not_compiled(
        clyote_core::product::binary::CLI,
        "ops expire snapshots",
        "iceberg",
        json,
    )
}

#[cfg(feature = "iceberg-rest")]
pub(crate) fn iceberg(mut args: IcebergArgs, json: bool) -> ExitCode {
    if let Err(code) = args
        .name
        .apply(&mut args.pipeline, "ops expire snapshots", json)
    {
        return code;
    }
    let loaded = match super::load_pipeline(args.pipeline.as_deref()) {
        Ok(loaded) => loaded,
        Err(failure) => {
            if json {
                let found: Vec<serde_json::Value> = failure.0.iter().map(found).collect();
                say(&serde_json::json!({"status": "error", "diagnostics": found}));
            }
            eprintln!("The configuration of `ops expire snapshots` is invalid.");
            eprint!("{}", failure.stderr_text());
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let mut secrets = match clyote_runtime::composition::secrets() {
        Ok(secrets) => secrets,
        Err(_) => {
            let message = "`ops expire snapshots` could not open its secret store.";
            if json {
                say(&serde_json::json!({"status": "error", "message": message}));
            }
            eprintln!("{message}");
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let retain = args.retain_snapshots as usize;
    let result = if args.plan {
        clyote_runtime::iceberg_publication::plan_maintenance(&loaded, &mut secrets, retain)
    } else {
        let question = format!(
            "Expire the old snapshots of the Iceberg tables of {}? The newest {retain} of each \
             stay, and the older ones can no longer be read.",
            loaded.pipeline_id
        );
        if let Err(exit) =
            clyote_runtime::consent::require(args.yes, &question, "ops expire snapshots", json)
        {
            return exit.0;
        }
        clyote_runtime::iceberg_publication::maintain_destination(&loaded, &mut secrets, retain)
    };
    match result {
        Ok(report) => {
            let mut codes = report.refused;
            codes.sort_unstable();
            codes.dedup();
            if json {
                let mut document = serde_json::json!({
                    "schema_version": 1,
                    "status": if codes.is_empty() { "ok" } else { "error" },
                    "pipeline": loaded.pipeline_id,
                    "plan": args.plan,
                    "retain_snapshots": retain,
                    "lines": report.lines,
                });
                if let Some(code) = codes.first() {
                    document["code"] = serde_json::json!(code);
                    document["codes"] = serde_json::json!(codes);
                    document = clyote_core::diagnostic_registry::with_hint(document);
                }
                say(&document);
            } else {
                for line in &report.lines {
                    clyote_runtime::outln!("{line}");
                }
            }
            if codes.is_empty() {
                ExitCode::from(EXIT_SUCCESS)
            } else {
                eprintln!("iceberg maintenance failed ({})", codes.join(", "));
                ExitCode::from(EXIT_FAILURE)
            }
        }
        Err(reason) => {
            // A refusal of the output contract is a registered code: it goes with its hint.
            let code = [
                clyote_core::commit::VERSION_NEWER,
                clyote_core::commit::VERSION_MISSING,
            ]
            .into_iter()
            .find(|code| reason == *code);
            if json {
                let mut document = serde_json::json!({
                    "status": "error",
                    "pipeline": loaded.pipeline_id,
                    "message": reason,
                });
                if let Some(code) = code {
                    document["code"] = serde_json::json!(code);
                    document = clyote_core::diagnostic_registry::with_hint(document);
                }
                say(&document);
            }
            let line = format!("iceberg maintenance failed ({reason})");
            match code {
                Some(code) => eprintln!("{}", clyote_runtime::view::failure_lines(code, line)),
                None => eprintln!("{line}"),
            }
            ExitCode::from(EXIT_FAILURE)
        }
    }
}

/// The one document of `--json`, on standard output; the text of a failure stays on standard error.
#[cfg(feature = "iceberg-rest")]
fn say(document: &serde_json::Value) {
    clyote_runtime::outln!("{document}");
}

#[cfg(feature = "iceberg-rest")]
fn found(diagnostic: &clyote_core::Diagnostic) -> serde_json::Value {
    clyote_core::diagnostic_registry::with_hint(serde_json::json!({
        "code": diagnostic.code,
        "document": diagnostic.document,
        "path": diagnostic.path,
        "message": diagnostic.message,
    }))
}
