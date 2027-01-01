//! The environment variables the product reads, each defined once.
//!
//! Code reads a variable through its constant here, never through a quoted name. The variables are
//! documented in `docs/operations/deployment-contract.md`, and the test `deployment_contract` keeps
//! the page and this table equal. `ALL` lists every constant, so a test can check what holds for
//! the whole table.
//!
//! The variables a test run reads are listed too, because product code reads them: they stay
//! unset in a shipped build, and the table says where each is read.

/// The first characters of every variable the product reads. A variable of a companion executable
/// has its name after this prefix and its own word (`TRANSFORM_`, `ENRICH_`).
pub const PREFIX: &str = "CLYOTE_";

// --- The executables a command starts. ---

/// The absolute path of the `clyote` executable, for the tools that start it.
pub const BIN: &str = "CLYOTE_BIN";
/// The absolute path of the operations executable.
pub const OPS_BIN: &str = "CLYOTE_OPS_BIN";
/// The absolute path of the MCP server executable, for `clyote mcp`.
pub const MCP_BIN: &str = "CLYOTE_MCP_BIN";
/// The absolute path of the transform executable.
pub const TRANSFORM_BIN: &str = "CLYOTE_TRANSFORM_BIN";
/// The absolute path of the enrichment executable.
pub const ENRICH_BIN: &str = "CLYOTE_ENRICH_BIN";

// --- Logging, per executable. ---

/// The level of the structured events of `clyote` and `clyote ops`.
pub const LOG_LEVEL: &str = "CLYOTE_LOG_LEVEL";
/// `1` to suppress progress and info events of `clyote` and `clyote ops`.
pub const QUIET: &str = "CLYOTE_QUIET";
/// The level of the structured events of `clyote-transform`.
pub const TRANSFORM_LOG_LEVEL: &str = "CLYOTE_TRANSFORM_LOG_LEVEL";
/// `1` to suppress progress and info events of `clyote-transform`.
pub const TRANSFORM_QUIET: &str = "CLYOTE_TRANSFORM_QUIET";
/// The level of the structured events of `clyote enrich`.
pub const ENRICH_LOG_LEVEL: &str = "CLYOTE_ENRICH_LOG_LEVEL";
/// `1` to suppress progress and info events of `clyote enrich`.
pub const ENRICH_QUIET: &str = "CLYOTE_ENRICH_QUIET";

// --- Where state and configuration live. ---

/// The control bucket that a hosted run reads its control state from.
pub const CONTROL_BUCKET: &str = "CLYOTE_CONTROL_BUCKET";
/// The bucket that coordinates OAuth token rotation, when it is not the control bucket.
pub const OAUTH_COORDINATION_BUCKET: &str = "CLYOTE_OAUTH_COORDINATION_BUCKET";
/// The directory of a user's configuration and control mirror.
pub const CONFIG_DIR: &str = "CLYOTE_CONFIG_DIR";
/// Where pipelines and manifests are read from: a folder, or the address of a published version.
/// `--config-location` says it for one command.
pub const CONFIG_LOCATION: &str = "CLYOTE_CONFIG_LOCATION";
/// The folder that holds the config a parent process already read, set for its children so that
/// they use the same version. Not for a person to set.
pub const CONFIG_SNAPSHOT: &str = "CLYOTE_CONFIG_SNAPSHOT";
/// The `--config-location` of a command, set for the children it starts so that a command they
/// suggest repeats it. Not for a person to set.
pub const CONFIG_LOCATION_OPTION: &str = "CLYOTE_CONFIG_LOCATION_OPTION";
/// The file of the pipeline a command was given, set by `clyote mcp` for the children it starts, so
/// that `FILE.PART` names a part of that file and never another file. Not for a person to set.
pub const PIPELINE_FILE: &str = "CLYOTE_PIPELINE_FILE";
/// A file of local secrets, for a run on a developer's machine.
pub const LOCAL_SECRETS_FILE: &str = "CLYOTE_LOCAL_SECRETS_FILE";
/// `off` to never read the project's `.env`; a server sets it for the children it starts. `always`
/// is accepted and changes nothing.
pub const DOTENV: &str = "CLYOTE_DOTENV";
/// The only names a process may take from a `.env`, separated by commas; set and empty, none.
/// `clyote mcp` sets it for the children it starts, from its `--secret-env`.
pub const DOTENV_NAMES: &str = "CLYOTE_DOTENV_NAMES";
/// The only references of a secret store a process may read, one a line; unset, any it names.
/// `clyote mcp` sets it for the children it starts, from its `--secret-ref`.
pub const SECRET_REFS: &str = "CLYOTE_SECRET_REFS";
/// The address of the published manifests, when not the public repository: a mirror.
pub const SOURCES_URL: &str = "CLYOTE_SOURCES_URL";
/// `off` stops a command from downloading a published manifest the project does not hold. A
/// service and `clyote mcp` without `--allow-effects` set it for the children they start.
pub const SOURCES_DOWNLOAD: &str = "CLYOTE_SOURCES_DOWNLOAD";
/// The hosts of your own that may get the login of a cloud provider that this machine has, as
/// `host` or `host:port`, separated by commas. Read from the environment alone, so that whoever writes a
/// document cannot widen it.
pub const IDENTITY_HOSTS: &str = "CLYOTE_IDENTITY_HOSTS";

// --- The daily look for a newer version. ---

/// Any value but `0` stops the daily look for a newer version and the line that tells of one.
/// `clyote list updates`, typed by a person, still looks.
pub const NO_UPDATE_CHECK: &str = "CLYOTE_NO_UPDATE_CHECK";

// --- Pins an operator sets so a run uses the documents they approved. ---

/// The SHA-256 of the Pipeline document a run must use.
pub const PIPELINE_CONFIG_SHA256: &str = "CLYOTE_PIPELINE_CONFIG_SHA256";
/// The SHA-256 of the manifest a run must use.
pub const MANIFEST_SHA256: &str = "CLYOTE_MANIFEST_SHA256";
/// The SHA-256 of the Pipeline document the MCP server may run an enrichment of.
pub const ENRICH_MCP_PIPELINE_SHA256: &str = "CLYOTE_ENRICH_MCP_PIPELINE_SHA256";

// --- Resources of the instance. ---

/// The memory of the instance, in bytes.
pub const INSTANCE_MEMORY_BYTES: &str = "CLYOTE_INSTANCE_MEMORY_BYTES";
/// The directory a deduplication run spills to.
pub const DEDUP_SPILL_DIR: &str = "CLYOTE_DEDUP_SPILL_DIR";
/// The most bytes a deduplication run spills.
pub const DEDUP_SPILL_MAX_BYTES: &str = "CLYOTE_DEDUP_SPILL_MAX_BYTES";

// --- The token limit of the installation. ---

/// The tokens the installation may spend in a period.
pub const TOKEN_LIMIT: &str = "CLYOTE_TOKEN_LIMIT";
/// The period of [`TOKEN_LIMIT`].
pub const TOKEN_LIMIT_PERIOD: &str = "CLYOTE_TOKEN_LIMIT_PERIOD";
/// The ledger the installation's token use is recorded in.
pub const TOKEN_LEDGER: &str = "CLYOTE_TOKEN_LEDGER";
/// The database user of a [`TOKEN_LEDGER`] that is a database.
pub const TOKEN_LEDGER_USERNAME: &str = "CLYOTE_TOKEN_LEDGER_USERNAME";
/// The secret reference to the password of a [`TOKEN_LEDGER`] that is a database.
pub const TOKEN_LEDGER_SECRET: &str = "CLYOTE_TOKEN_LEDGER_SECRET";
/// The schema of a [`TOKEN_LEDGER`] that is a database, when it is not `clyote`.
pub const TOKEN_LEDGER_SCHEMA: &str = "CLYOTE_TOKEN_LEDGER_SCHEMA";
/// The TLS mode of a [`TOKEN_LEDGER`] that is a database.
pub const TOKEN_LEDGER_SSL_MODE: &str = "CLYOTE_TOKEN_LEDGER_SSL_MODE";

// --- Trace context, passed from a parent process to a child. ---

/// The W3C `traceparent` of the parent's span.
pub const TRACEPARENT: &str = "CLYOTE_TRACEPARENT";
/// The W3C `tracestate` of the parent's span.
pub const TRACESTATE: &str = "CLYOTE_TRACESTATE";

// --- Documents held before they are written, passed from a parent process to a child. ---

/// `1` when the parent writes the documents it holds on the child's standard input.
pub const CANDIDATE_ON_STDIN: &str = "CLYOTE_CANDIDATE_ON_STDIN";

// --- The serve service. ---

/// The bearer token of `clyote serve`.
pub const SERVE_AUTH_TOKEN: &str = "CLYOTE_SERVE_AUTH_TOKEN";
/// The SHA-256 digest of the bearer token of `clyote serve`.
pub const SERVE_AUTH_TOKEN_SHA256: &str = "CLYOTE_SERVE_AUTH_TOKEN_SHA256";
/// The previous bearer token of `clyote serve`, accepted while the token is rotated.
pub const SERVE_AUTH_PREVIOUS_TOKEN: &str = "CLYOTE_SERVE_AUTH_PREVIOUS_TOKEN";
/// The digest of the previous bearer token of `clyote serve`.
pub const SERVE_AUTH_PREVIOUS_TOKEN_SHA256: &str = "CLYOTE_SERVE_AUTH_PREVIOUS_TOKEN_SHA256";
/// The name of the header that carries the bearer token of `clyote serve`.
pub const SERVE_AUTH_HEADER: &str = "CLYOTE_SERVE_AUTH_HEADER";
/// The longest wait, in seconds, after a failed timed run.
pub const SERVE_FAILURE_BACKOFF_MAX_SECONDS: &str = "CLYOTE_SERVE_FAILURE_BACKOFF_MAX_SECONDS";

// --- A destination's own switch. ---

/// The one operation tag an operator confirms as quiescent when the crash recovery of a Databricks
/// destination cannot find a lost statement id.
pub const DATABRICKS_QUIESCENT_OPERATION: &str = "CLYOTE_DATABRICKS_QUIESCENT_OPERATION";

// --- Read by product code in a test run only. ---

/// The named crash point at which a test build stops the process.
pub const TEST_ABORT_AT: &str = "CLYOTE_TEST_ABORT_AT";
/// The named point at which a test build holds the process.
pub const TEST_HOLD_AT: &str = "CLYOTE_TEST_HOLD_AT";
/// The path of a PEM root certificate a debug build adds to its HTTPS client.
pub const TEST_CA_CERT: &str = "CLYOTE_TEST_CA_CERT";
/// Set to make a debug build's source client refuse private, loopback and metadata destinations.
pub const TEST_EGRESS_STRICT: &str = "CLYOTE_TEST_EGRESS_STRICT";
/// The day a debug build counts the expiry of a secret from, as `YYYY-MM-DD`, in place of today.
pub const TEST_TODAY: &str = "CLYOTE_TEST_TODAY";
/// The address a debug build asks for the newest release, in place of the public one.
pub const TEST_RELEASE_URL: &str = "CLYOTE_TEST_RELEASE_URL";
/// `1` makes a debug build take standard error for a terminal when it decides whether to tell of a
/// newer version.
pub const TEST_STDERR_TERMINAL: &str = "CLYOTE_TEST_STDERR_TERMINAL";

/// What the crash point variable `variable` ([`TEST_ABORT_AT`] or [`TEST_HOLD_AT`]) holds in a
/// test build: a debug build, or one with the `crash-points` feature.
#[cfg(any(debug_assertions, feature = "crash-points"))]
pub fn crash_point(variable: &str) -> Option<String> {
    std::env::var(variable).ok()
}

/// A shipped build has no crash point, so it reads no such variable and cannot be made to stop or
/// wait by one.
#[cfg(not(any(debug_assertions, feature = "crash-points")))]
pub fn crash_point(_variable: &str) -> Option<String> {
    None
}

/// The user's own folder, for a process that is given no `HOME`: where samples and the cache of
/// sources are.
pub const OWN_FOLDER: &str = "CLYOTE_OWN_FOLDER";

/// Every variable above, for tests of the whole table.
pub const ALL: &[&str] = &[
    BIN,
    OPS_BIN,
    MCP_BIN,
    TRANSFORM_BIN,
    ENRICH_BIN,
    LOG_LEVEL,
    QUIET,
    TRANSFORM_LOG_LEVEL,
    TRANSFORM_QUIET,
    ENRICH_LOG_LEVEL,
    ENRICH_QUIET,
    CONTROL_BUCKET,
    OAUTH_COORDINATION_BUCKET,
    CONFIG_DIR,
    CONFIG_LOCATION,
    CONFIG_SNAPSHOT,
    CONFIG_LOCATION_OPTION,
    OWN_FOLDER,
    PIPELINE_FILE,
    LOCAL_SECRETS_FILE,
    DOTENV,
    DOTENV_NAMES,
    SECRET_REFS,
    SOURCES_URL,
    SOURCES_DOWNLOAD,
    IDENTITY_HOSTS,
    NO_UPDATE_CHECK,
    PIPELINE_CONFIG_SHA256,
    MANIFEST_SHA256,
    ENRICH_MCP_PIPELINE_SHA256,
    INSTANCE_MEMORY_BYTES,
    DEDUP_SPILL_DIR,
    DEDUP_SPILL_MAX_BYTES,
    TOKEN_LIMIT,
    TOKEN_LIMIT_PERIOD,
    TOKEN_LEDGER,
    TOKEN_LEDGER_USERNAME,
    TOKEN_LEDGER_SECRET,
    TOKEN_LEDGER_SCHEMA,
    TOKEN_LEDGER_SSL_MODE,
    TRACEPARENT,
    TRACESTATE,
    CANDIDATE_ON_STDIN,
    SERVE_AUTH_TOKEN,
    SERVE_AUTH_TOKEN_SHA256,
    SERVE_AUTH_PREVIOUS_TOKEN,
    SERVE_AUTH_PREVIOUS_TOKEN_SHA256,
    SERVE_AUTH_HEADER,
    SERVE_FAILURE_BACKOFF_MAX_SECONDS,
    DATABRICKS_QUIESCENT_OPERATION,
    TEST_ABORT_AT,
    TEST_HOLD_AT,
    TEST_CA_CERT,
    TEST_EGRESS_STRICT,
    TEST_TODAY,
    TEST_RELEASE_URL,
    TEST_STDERR_TERMINAL,
];

#[cfg(test)]
mod tests {
    use super::{ALL, PREFIX};
    use std::collections::BTreeSet;

    #[test]
    fn every_variable_starts_with_the_prefix_and_is_upper_case() {
        for name in ALL {
            assert!(name.starts_with(PREFIX), "{name} lacks the prefix");
            assert!(
                name.bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'),
                "{name} holds a character an environment variable name should not"
            );
        }
    }

    #[test]
    fn no_variable_is_listed_twice() {
        let distinct: BTreeSet<&&str> = ALL.iter().collect();
        assert_eq!(distinct.len(), ALL.len());
    }
}
