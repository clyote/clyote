//! The `clyote ops` executable: [`clyote_ops::run`] as a process.
use std::process::ExitCode;

fn main() -> ExitCode {
    clyote_ops::run(std::env::args_os().collect())
}
