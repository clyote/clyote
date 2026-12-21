//! The `clyote transform` executable: [`clyote_transform_cli::run`] as a process.
use std::process::ExitCode;

fn main() -> ExitCode {
    clyote_transform_cli::run(std::env::args_os().collect())
}
