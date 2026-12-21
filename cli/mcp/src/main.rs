//! The `clyote-mcp` executable: [`clyote_mcp::run`] as a process.
use std::process::ExitCode;

fn main() -> ExitCode {
    clyote_mcp::run(std::env::args_os().collect())
}
