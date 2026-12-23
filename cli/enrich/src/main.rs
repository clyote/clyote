//! The `clyote enrich` executable: [`clyote_enrich_cli::run`] as a process.
use std::process::ExitCode;

fn main() -> ExitCode {
    clyote_enrich_cli::run(std::env::args_os().collect())
}
