//! `clyote serve --rules`: the service that runs a Pipeline's transform stage when an upstream
//! pipeline commits. The listener is the stage's own, a child command of its surface that takes
//! this process's place.
use std::path::PathBuf;
use std::process::ExitCode;

use clyote_core::serve_auth::SERVE_ENV_VARIABLES;
use clyote_core::transform::Tool;
use clyote_runtime::companion::{self, forward};
use clyote_runtime::exit::EXIT_NOT_STARTED;

use super::ServeArgs;
use crate::commands::{config_dir, config_snapshot, log, stages};

/// The options of `clyote serve` that select the listener for commit events.
#[derive(clap::Args)]
pub(crate) struct CommitEvents {
    /// Run the pipeline's transform stage when a commit of an upstream pipeline matches a rule of
    /// this JSON file, in place of running the pipeline on request. The listener checks the same
    /// token and header variables, `CLYOTE_SERVE_AUTH_*`.
    #[arg(long, value_name = "FILE",
          conflicts_with_all = ["serve_project", "max_active_runs", "memory_limit_bytes"])]
    rules: Option<PathBuf>,
    /// With --rules: the stage that listens. Needed only when the pipeline has several.
    #[arg(long, value_name = "NAME", requires = "rules", hide = true)]
    pub(super) stage: Option<String>,
}

impl CommitEvents {
    pub(crate) fn asked(&self) -> bool {
        self.rules.is_some()
    }
}

/// Start the listener. It returns only when the listener did not start.
pub(crate) fn listen(args: &ServeArgs, events: &CommitEvents) -> ExitCode {
    let refused = |message: String| {
        eprintln!("{message}");
        ExitCode::from(EXIT_NOT_STARTED)
    };
    let (Some(pipeline), Some(rules)) = (args.pipeline.as_deref(), events.rules.as_deref()) else {
        return refused(
            "clyote serve --rules needs a pipeline: name one, or give its file.".to_owned(),
        );
    };
    let pipeline = config_dir::resolve_pipeline(pipeline);
    let snapshot = match config_snapshot::load(&pipeline) {
        Ok(snapshot) => snapshot,
        Err(error) => return refused(format!("clyote serve configuration: {error}")),
    };
    let pipeline = snapshot
        .as_ref()
        .map_or(&pipeline, |snapshot| &snapshot.pipeline);
    // A file that cannot be used is refused by the listener, which loads the Pipeline.
    let settings = clyote_core::settings::of_pipeline(pipeline).ok().flatten();
    // The listener is given this process's level.
    if let Some(settings) = &settings {
        clyote_runtime::cli::settings_log(settings);
    }
    let surface = stages::surface_of(Tool::Transform);
    let located = match companion::installed(surface) {
        Ok(located) => located,
        Err(why) => return refused(format!("{}: {}", companion::NOT_FOUND, why.trim_end())),
    };
    if let Err(message) = companion::verify(surface, &located) {
        return refused(message);
    }
    let (bind, port) = args.address(settings.as_ref());
    let bind = super::auth::resolved_bind_address(bind.as_deref());
    let listen = if bind.contains(':') {
        format!("[{bind}]:{port}")
    } else {
        format!("{bind}:{port}")
    };
    let mut command = located.command();
    command
        .arg("serve")
        .arg("--pipeline")
        .arg(pipeline)
        .arg("--rules")
        .arg(rules)
        .arg("--listen")
        .arg(listen);
    if let Some(stage) = &events.stage {
        command.arg("--stage").arg(stage);
    }
    // The listener authenticates its callers itself, so it keeps the tokens a stage's run does not
    // get.
    for name in SERVE_ENV_VARIABLES {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    let level = clyote_core::product::env::TRANSFORM_LOG_LEVEL;
    if std::env::var_os(level).is_none() {
        command.env(level, log::level().as_str());
    }
    forward::become_command(command)
}
