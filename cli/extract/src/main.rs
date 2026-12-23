//! The `clyote-extract` executable: [`clyote_extract::run`] as a process.
use std::process::ExitCode;

fn main() -> ExitCode {
    clyote_extract::run(std::env::args_os().collect())
}
