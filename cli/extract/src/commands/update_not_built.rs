//! `list updates` in a build without the `http` feature: the command says that it is not built, and no
//! line is said after a command.
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(clap::Args)]
pub(crate) struct UpdateArgs {
    /// The project: the directory that holds `pipelines/` and `manifests/`. Without it, the
    /// config location, else the current folder, else the configuration folder.
    #[arg(long, value_parser = crate::commands::project_dir::dir_parser())]
    dir: Option<PathBuf>,
}

/// `clyote list updates`.
pub(crate) fn run(args: UpdateArgs, json: bool) -> ExitCode {
    let _ = &args.dir;
    clyote_runtime::exit::command_not_compiled(
        clyote_core::product::binary::CLI,
        "list updates",
        "http",
        json,
    )
}

pub(crate) mod notice {
    use std::ffi::OsString;

    /// What one command does about the line: nothing, in this build.
    pub struct UpdateNotice;

    impl UpdateNotice {
        /// Before a command runs.
        #[must_use]
        pub fn start(_args: &[OsString], _child: bool) -> Self {
            Self
        }

        /// After the command.
        pub fn say(self) {}
    }
}
