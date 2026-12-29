//! What a command the server starts finds in its environment, by what it is started for.
use std::ffi::OsStr;
use std::process::Command;

use clyote_core::product::env::{
    CONFIG_DIR, CONTROL_BUCKET, DEDUP_SPILL_DIR, DEDUP_SPILL_MAX_BYTES, DOTENV, DOTENV_NAMES,
    IDENTITY_HOSTS, INSTANCE_MEMORY_BYTES, LOCAL_SECRETS_FILE, OWN_FOLDER, PIPELINE_CONFIG_SHA256,
    SECRET_REFS, SOURCES_DOWNLOAD, SOURCES_URL,
};
use clyote_runtime::companion::Located;

use super::Server;
use crate::stores::{Stores, secret_env};

/// The proxy of the machine, which the operator passes on for every call.
const PROXIES: [&str; 8] = [
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
];

/// What a store of Google Cloud signs in with.
const GOOGLE: [&str; 3] = [
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_CLOUD_QUOTA_PROJECT",
    "HOME",
];

/// The files of AWS keys, which a `HOME` given for Google Cloud would otherwise open.
const AWS_FILES: [&str; 2] = ["AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE"];

/// What a store of Amazon S3 signs in with.
const AWS: [&str; 11] = [
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_PROFILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_CONFIG_FILE",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_ROLE_ARN",
    "AWS_ROLE_SESSION_NAME",
];

/// What a store of Azure Blob Storage signs in with.
const AZURE: [&str; 5] = [
    "AZURE_FEDERATED_TOKEN_FILE",
    "AZURE_CLIENT_ID",
    "AZURE_TENANT_ID",
    "AZURE_AUTHORITY_HOST",
    "AZURE_STORAGE_SERVICE_ENDPOINT",
];

#[derive(Clone, Copy)]
pub(crate) enum ChildEnvironment {
    Probe,
    Clyote,
    /// What the command that reads a source is given, without the secrets: for a command that
    /// reads none, yet may need the settings the operator passed on, such as a proxy.
    Unkeyed,
    /// [`Self::Probe`] with the token limit and the ledger of the installation, which the
    /// description of an `enrich` stage names.
    Limits,
    Companion,
}

/// Whether every child is given `name`: where executables and certificates are, the server's
/// configuration folder, so that the folder the server checks is the one the child uses, the
/// list of `--secret-ref`, and where published manifests are read and whether any is
/// downloaded, which every command that loads a Pipeline asks. A child has no HOME: the samples
/// and the cache of the user are found by the folder the server names.
fn every_child(name: &OsStr) -> bool {
    name == CONFIG_DIR
        || name == OWN_FOLDER
        || name == SECRET_REFS
        || name == SOURCES_URL
        || name == SOURCES_DOWNLOAD
        || crate::BASE_ENVIRONMENT.iter().any(|base| name == *base)
}

/// The token limit and the ledger of the installation, which only the status and the description
/// of an `enrich` stage read.
const LEDGER: [&str; 7] = [
    clyote_core::product::env::TOKEN_LIMIT,
    clyote_core::product::env::TOKEN_LIMIT_PERIOD,
    clyote_core::product::env::TOKEN_LEDGER,
    clyote_core::product::env::TOKEN_LEDGER_USERNAME,
    clyote_core::product::env::TOKEN_LEDGER_SECRET,
    clyote_core::product::env::TOKEN_LEDGER_SCHEMA,
    clyote_core::product::env::TOKEN_LEDGER_SSL_MODE,
];

/// Whether the command of a call that reads what was committed is given `name`, for what
/// `stores` it opens. `status` is a call of the status tools. The token ledger is no part of it,
/// but for the status of an `enrich` stage: reading spends nothing.
pub(crate) fn read_allows(stores: &Stores, status: bool, name: &OsStr) -> bool {
    if every_child(name) {
        return true;
    }
    let Some(name) = name.to_str() else {
        return false;
    };
    name == IDENTITY_HOSTS
        || name == INSTANCE_MEMORY_BYTES
        || name == "OTEL_SDK_DISABLED"
        || name.starts_with("OTEL_EXPORTER_OTLP_")
        || PROXIES.contains(&name)
        // What `query` and `export` hold to: the pin of the document and the limits of a spill.
        || (!status
            && [PIPELINE_CONFIG_SHA256, DEDUP_SPILL_DIR, DEDUP_SPILL_MAX_BYTES].contains(&name))
        || (stores.ledger && LEDGER.contains(&name))
        || (stores.google && (GOOGLE.contains(&name) || (status && name == CONTROL_BUCKET)))
        || (stores.aws && AWS.contains(&name))
        || (stores.azure && AZURE.contains(&name))
        || (stores.hands_a_secret() && name == LOCAL_SECRETS_FILE)
}

impl ChildEnvironment {
    pub(super) fn allows(self, name: &OsStr) -> bool {
        if every_child(name) {
            return true;
        }
        let name = name.to_str();
        let cloud = matches!(
            name,
            Some(
                "GOOGLE_APPLICATION_CREDENTIALS"
                    | "GOOGLE_CLOUD_QUOTA_PROJECT"
                    | "HOME"
                    | IDENTITY_HOSTS
            )
        );
        match self {
            Self::Probe => false,
            Self::Limits => name.is_some_and(|name| LEDGER.contains(&name)),
            Self::Clyote | Self::Unkeyed => true,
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
            Self::Probe | Self::Unkeyed | Self::Limits | Self::Companion => {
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
    if !matches!(
        environment,
        ChildEnvironment::Probe | ChildEnvironment::Limits
    ) {
        crate::location::pass_to(&mut command);
    }
    published_only(&mut command);
    command
}

/// Run `program` for a call that reads what was committed, with only what `stores` needs to be
/// opened: the variables of their providers that the operator gave the server, the `env:`
/// variables they name that are on `--secret-env`, and as the only secret references those they
/// name and `--secret-ref` allows.
pub(crate) fn command_for_read(
    server: &Server,
    program: &Located,
    stores: &Stores,
    status: bool,
) -> Command {
    let mut command = program.command();
    let given = secret_env(server);
    let names: Vec<&str> = stores
        .env_names
        .intersection(&given)
        .map(String::as_str)
        .collect();
    let needed = |name: &OsStr| {
        names.iter().any(|needed| name == *needed) || (!names.is_empty() && name == DOTENV)
    };
    command
        .current_dir(server.workdir.root())
        .env_clear()
        .envs(
            server
                .environment
                .iter()
                .filter(|(name, _)| read_allows(stores, status, name) || needed(name))
                .map(|(name, value)| (name, value)),
        )
        .env(DOTENV_NAMES, names.join(","))
        // Always set: without the list the command would read any reference.
        .env(SECRET_REFS, stores.allowed_references(server).join("\n"));
    if names.is_empty() {
        command.env(DOTENV, "off");
    }
    if stores.aws {
        for file in AWS_FILES {
            if !server.environment.iter().any(|(name, _)| name == file) {
                command.env(file, "");
            }
        }
    }
    crate::location::pass_to(&mut command);
    published_only(&mut command);
    command
}

/// What a config location holds is what was published: no command adds to it or to its copy.
fn published_only(command: &mut Command) {
    if crate::location::root().is_some() {
        command.env(SOURCES_DOWNLOAD, "off");
    }
}
