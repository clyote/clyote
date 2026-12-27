//! What a command the server starts finds in its environment, by what it is started for.
use std::ffi::OsStr;
use std::process::Command;

use clyote_core::product::env::{
    CONFIG_DIR, DOTENV, DOTENV_NAMES, OWN_FOLDER, SECRET_REFS, SOURCES_DOWNLOAD, SOURCES_URL,
};
use clyote_runtime::companion::Located;

use super::Server;

#[derive(Clone, Copy)]
pub(crate) enum ChildEnvironment {
    Probe,
    Clyote,
    /// What the command that reads a source is given, without the secrets: for a command that
    /// reads none, yet may need the settings the operator passed on, such as a proxy.
    Unkeyed,
    Status {
        cloud: bool,
    },
    Companion,
}

impl ChildEnvironment {
    pub(super) fn allows(self, name: &OsStr) -> bool {
        // Every child gets the server's configuration folder, so that the folder the server checks
        // is the one the child uses, and the list of `--secret-ref`, which holds each of them.
        // Each one also gets where published manifests are read and whether any is downloaded:
        // every command that loads a Pipeline asks. A child has no HOME: the samples and the
        // cache of the user are found by the folder the server names.
        if name == CONFIG_DIR
            || name == OWN_FOLDER
            || name == SECRET_REFS
            || name == SOURCES_URL
            || name == SOURCES_DOWNLOAD
            || crate::BASE_ENVIRONMENT.iter().any(|base| name == *base)
        {
            return true;
        }
        let name = name.to_str();
        let cloud = matches!(
            name,
            Some(
                "GOOGLE_APPLICATION_CREDENTIALS"
                    | "GOOGLE_CLOUD_QUOTA_PROJECT"
                    | "HOME"
                    | clyote_core::product::env::IDENTITY_HOSTS
            )
        );
        match self {
            Self::Probe => false,
            Self::Clyote | Self::Unkeyed => true,
            Self::Status { cloud: enabled } => {
                enabled && (cloud || name == Some(clyote_core::product::env::CONTROL_BUCKET))
            }
            Self::Companion => {
                cloud
                    || name.is_some_and(|name| name.starts_with("OTEL_EXPORTER_OTLP_"))
                    || matches!(
                        name,
                        Some(
                            clyote_core::product::env::PIPELINE_CONFIG_SHA256
                                | clyote_core::product::env::TOKEN_LIMIT
                                | clyote_core::product::env::TOKEN_LIMIT_PERIOD
                                | clyote_core::product::env::TOKEN_LEDGER
                                | clyote_core::product::env::TOKEN_LEDGER_USERNAME
                                | clyote_core::product::env::TOKEN_LEDGER_SECRET
                                | clyote_core::product::env::TOKEN_LEDGER_SCHEMA
                                | clyote_core::product::env::TOKEN_LEDGER_SSL_MODE
                                | clyote_core::product::env::INSTANCE_MEMORY_BYTES
                                | clyote_core::product::env::DEDUP_SPILL_DIR
                                | clyote_core::product::env::DEDUP_SPILL_MAX_BYTES
                                | "OTEL_SDK_DISABLED"
                        )
                    )
            }
        }
    }

    /// What is set over the variables the child is given. Only the command that reads a source
    /// gets secrets: any other reads no `.env`, and its documents no `env:` variable, since the
    /// list of names it may read is empty.
    pub(super) fn overrides(self) -> &'static [(&'static str, &'static str)] {
        match self {
            Self::Clyote => &[],
            Self::Probe | Self::Unkeyed | Self::Status { .. } | Self::Companion => {
                &[(DOTENV, "off"), (DOTENV_NAMES, "")]
            }
        }
    }
}

/// Run an installed binary in the working directory with only the environment for its command.
pub(crate) fn command_for(
    server: &Server,
    program: &Located,
    environment: ChildEnvironment,
) -> Command {
    let mut command = program.command();
    // The names given with `--secret-env`.
    let listed = server
        .environment
        .iter()
        .find(|(name, _)| name == DOTENV_NAMES)
        .and_then(|(_, value)| value.to_str())
        .unwrap_or_default();
    let secret = |name: &OsStr| {
        matches!(environment, ChildEnvironment::Unkeyed)
            && listed.split(',').any(|listed| name == listed)
    };
    command
        .current_dir(server.workdir.root())
        .env_clear()
        .envs(
            server
                .environment
                .iter()
                .filter(|(name, _)| environment.allows(name) && !secret(name))
                .map(|(name, value)| (name, value)),
        )
        .envs(environment.overrides().iter().copied());
    if !matches!(environment, ChildEnvironment::Probe) {
        crate::location::pass_to(&mut command);
    }
    // What a config location holds is what was published: no command adds to it or to its copy.
    if crate::location::root().is_some() {
        command.env(SOURCES_DOWNLOAD, "off");
    }
    command
}
