//! The `clyote` executable: [`clyote::run`] as a process.
use std::process::ExitCode;

fn main() -> ExitCode {
    clyote::run(std::env::args_os().collect())
}
