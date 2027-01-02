//! The names that carry the product's name, each defined here once.
//!
//! Every crate that reaches `clyote-core` reads a product name from this module instead of
//! spelling it: the executables, the environment variable prefix and the variables themselves, the
//! diagnostic code prefix, the document identifiers, the HTTP header names, the MCP server and
//! resource names and the directory a user's configuration lives in. A new name that carries the
//! product's name is added here, next to its neighbours, and used by path.
//!
//! Three kinds of name are not here and must not be added here:
//!
//! - Stored names (`_clyote_*` columns, the `_clyote` hidden area, `clyote_*` control tables,
//!   ownership markers, hashed identity strings). They sit in users' destinations and keep their
//!   own single definitions beside the code that reads them (`output_contract`, `commit::hidden_area`,
//!   each adapter's control table).
//! - Individual diagnostic codes. A code is a literal that the registry
//!   (`core/core/registry/*.tsv`) and the reference pages name; only the prefix is defined here.
//! - Telemetry names. Each instrument, span and attribute is a literal that the guard test
//!   `telemetry_docs` reads and compares with `docs/operations/observability.md`; only the
//!   namespace and the service names are defined here.
//!
//! `cli/extract/tests/architecture.rs` counts the literals that still spell these names outside this
//! module (`product_names_are_defined_once`), and its ceilings only go down.

/// The product name as it is written in file and directory names, client identifiers and prefixes.
pub const NAME: &str = "clyote";

/// The product name as it is written in titles.
pub const DISPLAY_NAME: &str = "Clyote";

/// The `User-Agent` of a request to a source, unless the manifest sets its own header: the
/// product name and version, nothing about the machine or its user.
pub const USER_AGENT: &str = concat!("clyote/", env!("CARGO_PKG_VERSION"));

pub mod env;

/// What a user types for each surface. A surface states this as its identity with `--version`, which
/// the companions verify, and shows it in help, errors and hints.
pub mod command {
    /// Extract and load, and the word every other surface follows.
    pub const CLI: &str = "clyote";
    /// The transform commands.
    pub const TRANSFORM: &str = "clyote transform";
    /// The enrichment commands.
    pub const ENRICH: &str = "clyote enrich";
    /// The operator commands.
    pub const OPS: &str = "clyote ops";
    /// The Model Context Protocol server.
    pub const MCP: &str = "clyote mcp";
}

/// The executable files a build can produce, and the `service.name` of each surface's telemetry.
/// Only the first is shipped; the others are never shown to a user.
pub mod binary {
    /// The extraction and load executable.
    pub const CLI: &str = "clyote";
    /// The operator commands that ship apart from the runtime executable.
    pub const OPS: &str = "clyote-ops";
    /// The Model Context Protocol server.
    pub const MCP: &str = "clyote-mcp";
    /// The transform tool.
    pub const TRANSFORM: &str = "clyote-transform";
    /// The enrichment tool.
    pub const ENRICH: &str = "clyote-enrich";
}

/// The directory a user's configuration lives in, below the platform's configuration directory.
pub const CONFIG_DIRECTORY_NAME: &str = "clyote";

/// The directory in a pipelines project that the product keeps local state in, and that the
/// project's `.gitignore` names.
pub const PROJECT_DIRECTORY: &str = ".clyote";

/// The file that marks a folder as one of samples: nothing is deleted from a folder without it.
pub const SAMPLE_AREA_MARK: &str = ".clyote-sample-area";

/// The directory under a person's home folder that the product keeps their configuration and local
/// runs in ([`crate::home`]).
pub const HOME_DIRECTORY: &str = ".clyote";

/// The diagnostic codes.
pub mod diagnostic {
    /// The first characters of every diagnostic code the product prints.
    pub const PREFIX: &str = "CLY-";

    /// Whether `text` starts with the diagnostic code prefix. It does not check that the rest of
    /// `text` is a registered code: use `diagnostic_registry::lookup` for that.
    pub fn has_prefix(text: &str) -> bool {
        text.starts_with(PREFIX)
    }
}

/// The telemetry names.
pub mod telemetry {
    /// The namespace of the instruments, spans and attributes of the runtime executable and the
    /// libraries: every such name is this, then a lower-case dotted path.
    pub const NAMESPACE: &str = "clyote.";
    /// The event of an enrich stage that `clyote serve` will not run.
    pub const SERVE_STAGE_NOT_RUN_EVENT: &str = "clyote_serve_stage_not_run";
    /// A tick of a schedule that `serve` holds until the run before it ends or a slot frees.
    pub const SERVE_TICK_HELD_EVENT: &str = "clyote_serve_tick_held";
    /// The attribute of the span of a run that holds the `record_as` of its destination.
    pub const RUN_RECORD_AS: &str = "clyote.destination.record_as";
    /// The spans of `clyote remove`.
    pub const REMOVE_PIPELINE: &str = "clyote.remove.pipeline";
    pub const REMOVE_MANIFEST: &str = "clyote.remove.manifest";
    pub const REMOVE_STAGE: &str = "clyote.remove.stage";
    pub const REMOVE_SAMPLE: &str = "clyote.remove.sample";
    /// The span of one download of a published manifest.
    pub const SOURCE_PULL: &str = "clyote.source.pull";
    /// The spans of `clyote check` and of `clyote list streams`, whether a pipeline or a source is
    /// named.
    pub const CHECK: &str = "clyote.check";
    pub const LIST_STREAMS: &str = "clyote.list.streams";
    /// The span of `clyote list updates`, the look for newer versions.
    pub const UPDATE: &str = "clyote.update";
    /// The spans of `clyote validate` with the word that says what is checked.
    pub const VALIDATE_PIPELINE: &str = "clyote.validate.pipeline";
    pub const VALIDATE_MANIFEST: &str = "clyote.validate.manifest";
    pub const VALIDATE_PROJECT: &str = "clyote.validate.project";
    /// The spans of `clyote publish config` and of `clyote list config-versions`.
    pub const PUBLISH_CONFIG: &str = "clyote.publish.config";
    pub const LIST_CONFIG_VERSIONS: &str = "clyote.list.config_versions";
}

/// What a PostgreSQL control store keeps beside its table so that a person reads the runs in SQL:
/// the views, named after the table they read, the functions they call, and the comment that marks
/// a view and gives its version. A release never renames one.
pub mod run_views {
    pub const RUNS: &str = "clyote_control_runs";
    pub const RUN_STREAMS: &str = "clyote_control_run_streams";
    pub const CURSORS: &str = "clyote_control_cursors";
    pub const CHECKS: &str = "clyote_control_checks";
    pub const RUNNING: &str = "clyote_control_running";
    pub const MODEL_SPEND: &str = "clyote_control_model_spend";

    pub const JSON_FUNCTION: &str = "clyote_json";
    pub const TIME_FUNCTION: &str = "clyote_time";
    pub const COUNT_FUNCTION: &str = "clyote_count";
    pub const STREAM_FUNCTION: &str = "clyote_stream";

    /// The start of the comment of a view; the version of the relations follows.
    pub const MARKER: &str = "clyote:run-view:v";
}

/// Where a newer release is looked for, and what each way of installing leaves on a machine.
pub mod release {
    /// The newest release of the program: a public document of GitHub, read with no login.
    pub const LATEST_URL: &str = "https://api.github.com/repos/clyote/clyote/releases/latest";
    /// What fetches `install.sh` of the newest release, before the shell that runs it.
    pub const SCRIPT_DOWNLOAD: &str = "curl -fsSL https://clyote.com/install.sh";
    /// The record `install.sh` writes beside the program it installs.
    pub const SCRIPT_RECEIPT: &str = ".clyote-install";
    /// The page that says how each way of installing takes a new version.
    pub const UPGRADING_URL: &str =
        "https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md#upgrade";
    /// Where the published container image holds the program, and the notices beside it.
    pub const IMAGE_PROGRAM: &str = "/usr/local/bin/clyote";
    pub const IMAGE_NOTICES: &str = "/usr/share/doc/clyote/THIRD_PARTY_NOTICES";
}

/// The identifiers of the documents a user writes.
pub mod document {
    /// The only `api_version` a document may declare.
    pub const API_VERSION: &str = "clyote/v1";
    /// The refusal of a source document that declares another `api_version`.
    pub const SOURCE_API_VERSION_REQUIRED: &str = "Source api_version must be clyote/v1.";
    /// The manifest key that names the oldest release that reads it, and its JSON pointer.
    pub const MIN_VERSION_KEY: &str = "min_clyote";
    pub const MIN_VERSION_PATH: &str = "/min_clyote";
    /// The refusal of a manifest whose [`MIN_VERSION_KEY`] is newer than the running release.
    pub const MANIFEST_NEEDS_NEWER: &str = "The manifest needs a newer Clyote than this one: install the version that min_clyote names, or a newer one.";
    /// The `kind` of the view document the product generates for the output of an earlier stage.
    pub const VIEW_KIND: &str = "clyote-view";
}

/// The names of the structured events on stderr that code reads by name.
pub mod event {
    /// What every event name starts with.
    pub const PREFIX: &str = "clyote_";
    pub const RUN_PROGRESS: &str = "clyote_run_progress";
    pub const RUN_LIFECYCLE: &str = "clyote_run_lifecycle";
    pub const RUN_TERMINAL: &str = "clyote_run_terminal";
    pub const RUN_START_FAILED: &str = "clyote_run_start_failed";
    pub const RUN_RESOURCES: &str = "clyote_run_resources";
    /// The destination refuses a run that keeps one version of each record.
    pub const RUN_DEDUP_REFUSED: &str = "clyote_run_dedup_refused";
    /// What one run read and wrote of a table it merged one file at a time.
    pub const RUN_MERGED_BY_FILE: &str = "clyote_run_merged_by_file";
    /// Where the table of one stream is written, and what became of it.
    pub const TABLE_FOLDER: &str = "clyote_table_folder";
    /// A stream that does not paginate got a response that says there is more.
    pub const MORE_PAGES: &str = "clyote_more_pages";
    /// A stream's cursor cannot be read in some records, loses records or repeats them.
    pub const CURSOR_WARNING: &str = "clyote_cursor_warning";
    /// A run began with a stream that waited in the runs before it.
    pub const STREAM_TURN: &str = "clyote_stream_turn";
    /// `parallel` asked for more at once than the run reads or writes.
    pub const PARALLEL_ADJUSTED: &str = "clyote_parallel_adjusted";
    /// A `notify` target did not get its notice.
    pub const NOTIFY_NOT_DELIVERED: &str = "clyote_notify_not_delivered";
    /// A secret of a Pipeline expires within 14 days, or its date has passed.
    pub const SECRET_EXPIRING: &str = "clyote_secret_expiring";
    /// A command took the value of a variable the process did not have from a `.env`.
    pub const DOTENV_USED: &str = "clyote_dotenv_used";
    /// A command downloaded a published manifest the project did not hold.
    pub const SOURCE_DOWNLOADED: &str = "clyote_source_downloaded";
    /// The headers of the collector of `settings.yaml` could not be read.
    pub const TELEMETRY_SETTINGS_SECRET_UNAVAILABLE: &str =
        "clyote_telemetry_settings_secret_unavailable";
}

/// The names of HTTP headers and schema keywords the product defines.
pub mod header {
    /// The header that carries the serve token of `clyote serve`, unless the operator names another.
    pub const SERVE_TOKEN: &str = "X-Clyote-Token";
    /// The same header, in the lower case an HTTP library requires of a static name.
    pub const SERVE_TOKEN_LOWER: &str = "x-clyote-token";
    /// The header a caller of `clyote serve` sets to make a request safe to repeat.
    pub const IDEMPOTENCY_KEY: &str = "x-clyote-idempotency-key";
    /// The header a webhook manifest reads the stream position from, by default.
    pub const WEBHOOK_POSITION: &str = "X-Clyote-Webhook-Position";
    /// The schema keyword of a column that `destination.record_as: flat` opened: the names,
    /// outermost first, that lead to its value in the record.
    pub const RECORD_PATH: &str = "x-clyote-path";
    /// The schema keywords of an exact `number` column.
    pub const DECIMAL_PRECISION: &str = "x-clyote-precision";
    pub const DECIMAL_SCALE: &str = "x-clyote-scale";
}

/// The Model Context Protocol server's names.
pub mod mcp {
    /// `serverInfo.name`.
    pub const SERVER_NAME: &str = super::NAME;
    /// `serverInfo.title`.
    pub const SERVER_TITLE: &str = super::DISPLAY_NAME;
    /// The scheme of the resources the server offers.
    pub const RESOURCE_SCHEME: &str = "clyote://";
}

/// A resource URI of the Model Context Protocol server: the scheme, then `$path`. A macro so that
/// a `const` item can build it.
#[macro_export]
macro_rules! resource_uri {
    ($path:literal) => {
        concat!("clyote://", $path)
    };
}

/// The path of the agent skill below a directory of agent files. A macro so that `include_str!`
/// can build with it.
#[macro_export]
macro_rules! skill_path {
    () => {
        "skills/clyote/SKILL.md"
    };
}

/// The path of the subagent file below a directory of agent files.
#[macro_export]
macro_rules! subagent_path {
    () => {
        "agents/clyote.md"
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_executables_are_the_product_name_and_its_companions() {
        assert_eq!(binary::CLI, NAME);
        for companion in [binary::OPS, binary::MCP, binary::TRANSFORM, binary::ENRICH] {
            assert!(
                companion.starts_with(&format!("{NAME}-")),
                "{companion} is not named after the product"
            );
        }
    }

    #[test]
    fn each_command_is_the_product_name_and_its_word() {
        assert_eq!(command::CLI, NAME);
        for (command, executable) in [
            (command::TRANSFORM, binary::TRANSFORM),
            (command::ENRICH, binary::ENRICH),
            (command::OPS, binary::OPS),
            (command::MCP, binary::MCP),
        ] {
            assert_eq!(command, executable.replacen('-', " ", 1));
        }
    }

    #[test]
    fn the_resource_macro_builds_the_scheme_then_the_path() {
        assert_eq!(
            resource_uri!("docs/reference/glossary.md"),
            format!("{}docs/reference/glossary.md", mcp::RESOURCE_SCHEME)
        );
    }

    #[test]
    fn the_header_names_agree_in_case() {
        assert!(header::SERVE_TOKEN.eq_ignore_ascii_case(header::SERVE_TOKEN_LOWER));
        assert_eq!(
            header::SERVE_TOKEN_LOWER,
            header::SERVE_TOKEN_LOWER.to_ascii_lowercase()
        );
        assert!(header::IDEMPOTENCY_KEY.starts_with("x-"));
    }

    #[test]
    fn the_diagnostic_prefix_is_found_only_at_the_start() {
        let code = format!("{}CLI-PIPELINE-REQUIRED", diagnostic::PREFIX);
        assert!(diagnostic::has_prefix(&code));
        assert!(!diagnostic::has_prefix(&format!(" {code}")));
        assert!(!diagnostic::has_prefix("PIPELINE-REQUIRED"));
    }

    #[test]
    fn the_telemetry_namespace_is_the_product_name_and_a_dot() {
        assert_eq!(telemetry::NAMESPACE, format!("{NAME}."));
    }
}
