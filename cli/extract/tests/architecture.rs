//! Workspace architecture guard: the core stays provider-agnostic and no
//! source file grows into a monolith. Known violations are allowlisted with the unit
//! that removes them. The allowlist is a ratchet: recorded sizes must match exactly,
//! so a file that shrinks must lower its entry and can never grow back.
//!
//! Scope: crate-level dependency edges declared in workspace manifests and non-test
//! source size. Transitive third-party IO pulled in by a dependency's features, and IO
//! written directly in core source, are out of scope here.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

// The commands the tracked texts write are in the form the program prints.
#[path = "architecture/command_forms.rs"]
mod command_forms;
// The links to a section of a document find it.
#[path = "architecture/doc_anchors.rs"]
mod doc_anchors;
// The direction of the dependencies between the member crates, read from `cargo metadata`.
#[path = "architecture/dependency_direction.rs"]
mod dependency_direction;
// No text of the program teaches a former form of a command.
#[path = "architecture/former_forms.rs"]
mod former_forms;

const MAX_NON_TEST_LINES: usize = 1_500;

const CORE: &str = "clyote-core";

/// The crates that name no provider: the core, and the contract layer once step 7 of the
/// crate-boundaries plan creates it.
const NEUTRAL_CRATES: &[&str] = &[CORE, "clyote-contract"];

/// Crates that implement external effects. The core may never reach one. `clyote-object-store` is
/// listed here although it performs no I/O itself: it is the commit protocol's object store over the
/// storage client port, which the cloud object destinations share, and it names no provider.
const ADAPTERS: &[&str] = &[
    "clyote-aws-secrets",
    "clyote-azure-blob",
    "clyote-azure-blob-client",
    "clyote-bigquery",
    "clyote-clickhouse",
    "clyote-databricks",
    "clyote-duckdb",
    "clyote-mssql",
    "clyote-formats",
    "clyote-gcp-auth",
    "clyote-gcs",
    "clyote-gcs-client",
    "clyote-http",
    "clyote-iceberg",
    "clyote-kafka",
    "clyote-local",
    "clyote-mysql",
    "clyote-object-store",
    "clyote-postgres",
    "clyote-pubsub",
    "clyote-redshift",
    "clyote-s3",
    "clyote-s3-client",
    "clyote-secret-manager",
    "clyote-sheets",
    "clyote-snowflake",
    "clyote-view",
    "clyote-files",
];

/// The shared runtime library used by both `clyote-extract` and `clyote-transform-cli`
/// (`core/runtime`).
const RUNTIME: &str = "clyote-runtime";

/// The command surfaces, each a library with a thin executable, and the `clyote` binary that holds
/// them: extract and load (`clyote-extract`), the operator commands (`clyote-ops`), the
/// `clyote-transform` transform tool (`clyote-transform-cli`), the `clyote-enrich` enrichment tool
/// (`clyote-enrich-cli`) and the Model Context Protocol server (`clyote-mcp`), which composes no
/// source or destination type itself and runs `clyote` instead. Only [`PRODUCT_BINARY`] depends on
/// one.
const COMPOSITION_ROOTS: &[&str] = &[
    PRODUCT_BINARY,
    "clyote-extract",
    "clyote-ops",
    "clyote-transform-cli",
    "clyote-enrich-cli",
    MCP_SERVER,
];

/// The package of the `clyote` executable (`cli/clyote`): it chooses a command surface and holds no
/// logic of its own. It links every surface, so it is not an extract-and-load root.
const PRODUCT_BINARY: &str = "clyote";

/// The surfaces [`PRODUCT_BINARY`] holds behind a feature each; `clyote-extract` it always holds.
const OPTIONAL_SURFACES: &[(&str, &str)] = &[
    ("transform", "clyote-transform-cli"),
    ("enrich", "clyote-enrich-cli"),
    ("ops", "clyote-ops"),
    ("mcp", MCP_SERVER),
];

/// The Model Context Protocol server's package (`cli/mcp`, binary `clyote-mcp`).
const MCP_SERVER: &str = "clyote-mcp";

/// The workspace crates `clyote-mcp` may depend on: the core, for the document parser and the
/// diagnostic registry, and the shared runtime, for the exit codes. Every command is run through
/// the `clyote` executable, so the server needs no source or destination type and no other tool.
const MCP_SERVER_ALLOWED: &[&str] = &[CORE, RUNTIME];

/// The composition roots that extract and load. They never reach the transform: not under any
/// feature set, and not through a dependency.
const EXTRACT_LOAD_ROOTS: &[&str] = &["clyote-extract", "clyote-ops"];

/// The transform tool's package. Together with [`CLYOTE_TRANSFORM_ENGINES`] it is what the extract-and-load roots
/// never depend on.
const CLYOTE_TRANSFORM_CLI: &str = "clyote-transform-cli";

/// The enrichment tool's package. It is a composition root like [`CLYOTE_TRANSFORM_CLI`].
const CLYOTE_ENRICH_CLI: &str = "clyote-enrich-cli";

/// The enrichment engine's package (library `clyote-enrich`, `engine/enrich`). Like `clyote-transform`, it depends on
/// third-party crates only. It is a transform-class crate for every edge rule: core, adapters and
/// the shared runtime never depend on it, and only [`CLYOTE_ENRICH_CLI`] does.
const CLYOTE_ENRICH_ENGINES: &[&str] = &["clyote-enrich-engine"];

/// The Clyote Enrich crates. `clyote`, `clyote-ops`, `clyote-transform-cli` and `clyote-runtime` never depend on one.
const CLYOTE_ENRICH_CRATES: &[&str] = &["clyote-enrich-cli", "clyote-enrich-engine"];

/// The crates `clyote-enrich-cli` never depends on, under any feature set: the extract-and-load tools,
/// the transform tool and library, and any SQL engine (`datafusion*`).
const CLYOTE_ENRICH_CLI_FORBIDDEN: &[&str] = &[
    "clyote",
    "clyote-extract",
    "clyote-ops",
    "clyote-transform",
    "clyote-transform-cli",
];

/// The workspace crates `clyote-enrich-cli` may depend on. `clyote-core` is a recorded exception: the commit
/// and run types live there until the core split moves them into `common`, and then the
/// entry leaves this list. `clyote-http` and `clyote-gcp-auth` are for the Vertex client.
/// `clyote-formats` types each output table's rows (the declared Arrow schema) and `clyote-iceberg`
/// registers the Iceberg table rules the destination documents load with, as `clyote-transform-cli` does.
const CLYOTE_ENRICH_CLI_ALLOWED: &[&str] = &[
    "clyote-enrich-engine",
    "clyote-core",
    "clyote-runtime",
    // The one registration of every destination; nothing else of the crate is named.
    "clyote-destinations",
    "clyote-formats",
    "clyote-iceberg",
    "clyote-files",
    "clyote-gcs",
    "clyote-local",
    "clyote-gcs-client",
    "clyote-gcp-auth",
    "clyote-http",
    // Dev-dependency only: the drift event test sends `taxonomy.proposed` to a loopback Pub/Sub fake.
    "clyote-pubsub",
];

/// The crates `clyote-transform-cli` and `clyote-runtime` never depend on, under any feature set: the
/// extract-and-load package and the Clyote Enrich crates.
const CLYOTE_TRANSFORM_CLI_FORBIDDEN: &[&str] = &[
    "clyote",
    "clyote-extract",
    "clyote-enrich-cli",
    "clyote-enrich-engine",
];

/// The crates `clyote-runtime` additionally never depends on, under any feature set: the transform
/// library, its CLI, or the extract-and-load tools.
const RUNTIME_FORBIDDEN: &[&str] = &[
    "clyote",
    "clyote-extract",
    "clyote-transform-cli",
    "clyote-transform",
    "clyote-ops",
    "clyote-enrich-cli",
    "clyote-enrich-engine",
];

/// Transport crate allowed on `clyote-transform-cli` and `clyote-runtime` ONLY behind opt-in features
/// (`events` for Pub/Sub, `iceberg-rest`, `biglake` and their union `iceberg` for Iceberg REST and
/// BigLake catalogs, and, on `clyote-runtime`, `aws-secrets` for the `awssm:` secret backend).
const HTTP_CRATE: &str = "clyote-http";

/// Features of `clyote-runtime` permitted to pull [`HTTP_CRATE`].
const HTTP_ALLOWED_FEATURES: &[&str] = &[
    "events",
    "iceberg-rest",
    "biglake",
    "iceberg",
    "aws-secrets",
];

/// Features of `clyote-transform-cli` permitted to pull [`HTTP_CRATE`]: the publication features, and each
/// destination the one registration compiles in on request, whose client speaks HTTP.
const CLYOTE_TRANSFORM_CLI_HTTP_FEATURES: &[&str] = &[
    "events",
    "iceberg-rest",
    "biglake",
    "iceberg",
    "s3",
    "azure",
    "bigquery",
    "databricks",
];

/// The GCS destination. A build that stores to GCS alone contains no BigQuery, Pub/Sub or Sheets code,
/// so the crate never reaches [`GCS_FORBIDDEN`] by construction, through any dependency or feature.
const GCS: &str = "clyote-gcs";

/// The crates the GCS destination never reaches: the BigQuery destination, the domain-event publisher
/// and the Google Sheets source.
const GCS_FORBIDDEN: &[&str] = &["clyote-bigquery", "clyote-pubsub", "clyote-sheets"];

/// The workspace areas a `core/` crate never depends on: shared crates serve every provider, so
/// none of them may name one.
const PROVIDER_AREAS: &[&str] = &["destinations/", "adapters/", "providers/"];

/// The `core/` crates that may name providers: the shared runtime wires the adapters that `clyote`
/// and `clyote-transform-cli` compile in behind its features.
const COMMON_EXEMPT: &[&str] = &[RUNTIME, "clyote-destinations"];

/// The crate that holds the destination runtimes of the object path and the one registration every
/// binary calls (`core/destinations`). Like the shared runtime it names the adapters its features
/// compile in; unlike an adapter it is no destination's contract. Binaries depend on it, adapters
/// and the core never do.
const DESTINATION_RUNTIMES: &[&str] = &["clyote-destinations"];

/// The prefix of the SQL engine's crates. The extract-and-load roots never depend on one.
const SQL_ENGINE_PREFIX: &str = "datafusion";

/// Maintainer tools and benchmarks: not shipped. They may use any crate, but nothing may depend
/// on them.
const TOOLING: &[&str] = &[
    "clyote-ci",
    "clyote-cloud-run-benchmark",
    "clyote-memory-benchmark",
    "clyote-reference-reconcile",
];

/// Test support: libraries that only tests link, through `[dev-dependencies]`. They depend on no
/// workspace crate, and no crate may take one as a normal dependency.
const TEST_SUPPORT: &[&str] = &["clyote-test-fixtures"];

/// Transform crates: the SQL engine and the conversion from raw batches to derived batches
/// . They depend on third-party crates only, never on a workspace crate. Core and
/// adapters never depend on them. Only the `clyote-transform-cli` composition root does, and `clyote` and
/// `clyote-ops` never do.
const CLYOTE_TRANSFORM_ENGINES: &[&str] = &["clyote-transform"];

/// Third-party crates that mean cloud, network, storage, or file-format IO. Maintain
/// this list when adding a dependency to the core or its reachable crates.
const IO_SDK_PREFIXES: &[&str] = &[
    "google-cloud-",
    "google-apis-",
    "gcp_auth",
    "yup-oauth2",
    "aws-",
    "azure_",
    "object_store",
    "reqwest",
    "ureq",
    "hyper",
    "h2",
    "tonic",
    "tokio",
    "tiny_http",
    "rustls",
    "parquet",
    "arrow",
    "apache-avro",
    "postgres",
    "postgres-native-tls",
    "native-tls",
    "openssl",
];

/// Known dependency edges that break the rules, with the unit that removes them (or
/// `permanent:` and the reason).
const ALLOWED_EDGES: &[(&str, &str, &str)] = &[
    (
        "clyote",
        "clyote-extract",
        "permanent: the `clyote` binary runs the extract-and-load commands",
    ),
    (
        "clyote",
        "clyote-transform-cli",
        "permanent: the `clyote` binary runs `clyote transform`, behind the `transform` feature",
    ),
    (
        "clyote",
        "clyote-enrich-cli",
        "permanent: the `clyote` binary runs `clyote enrich`, behind the `enrich` feature",
    ),
    (
        "clyote",
        "clyote-ops",
        "permanent: the `clyote` binary runs `clyote ops`, behind the `ops` feature",
    ),
    (
        "clyote",
        "clyote-mcp",
        "permanent: the `clyote` binary runs `clyote mcp`, behind the `mcp` feature",
    ),
    (
        "clyote-snowflake",
        "clyote-http",
        "permanent: the Snowflake SQL API client sends through the shared hardened HTTP client",
    ),
    (
        "clyote-databricks",
        "clyote-formats",
        "permanent: Databricks stages Parquet through the shared bounded writer",
    ),
    (
        "clyote-databricks",
        "clyote-http",
        "permanent: Databricks uses the shared hardened HTTP builder",
    ),
    (
        "clyote-local",
        "clyote-object-store",
        "permanent: the local destination publishes its readable folders with the publication of the shared object store, over files",
    ),
    (
        "clyote-gcs",
        "clyote-object-store",
        "permanent: the Cloud Storage destination runs the shared object store, which is generic over the storage client port",
    ),
    (
        "clyote-gcs-client",
        "clyote-object-store",
        "permanent: the Cloud Storage client implements the storage client port that the shared object store is generic over",
    ),
    (
        "clyote-azure-blob",
        "clyote-object-store",
        "permanent: the Azure Blob Storage destination runs the shared object store over its Blob client",
    ),
    (
        "clyote-azure-blob",
        "clyote-azure-blob-client",
        "permanent: the destination builds the Blob client that its document names",
    ),
    (
        "clyote-azure-blob",
        "clyote-http",
        "permanent: the destination builds the egress and plain-HTTP settings its Blob client runs on, through the shared HTTP builder",
    ),
    (
        "clyote-azure-blob-client",
        "clyote-object-store",
        "permanent: the Blob client implements the storage client port that the shared object store is generic over",
    ),
    (
        "clyote-azure-blob-client",
        "clyote-http",
        "permanent: the Blob client sends its requests through the shared hardened HTTP stack",
    ),
    (
        "clyote-s3",
        "clyote-object-store",
        "permanent: the S3 destination runs the shared object store over its S3 client",
    ),
    (
        "clyote-s3",
        "clyote-s3-client",
        "permanent: the destination builds the S3 client that its document names",
    ),
    (
        "clyote-s3",
        "clyote-http",
        "permanent: the destination builds the egress policy its S3 client runs under, through the shared HTTP builder",
    ),
    (
        "clyote-s3-client",
        "clyote-object-store",
        "permanent: the S3 client implements the storage client port that the shared object store is generic over",
    ),
    (
        "clyote-s3-client",
        "clyote-http",
        "permanent: the S3 client sends its requests through the shared hardened HTTP stack",
    ),
    (
        "clyote-aws-secrets",
        "clyote-s3-client",
        "permanent: the AWS Secrets Manager reader signs its requests with the S3 client's SigV4 signer and credential chain",
    ),
    (
        "clyote-aws-secrets",
        "clyote-http",
        "permanent: the AWS Secrets Manager reader sends its requests through the shared hardened HTTP stack",
    ),
    (
        "clyote-redshift",
        "clyote-s3-client",
        "permanent: the Redshift adapter signs its Data API requests with the S3 client's SigV4 signer and credential chain",
    ),
    (
        "clyote-redshift",
        "clyote-http",
        "permanent: the Redshift adapter sends its Data API requests through the shared hardened HTTP stack",
    ),
    (
        "clyote-bigquery",
        "clyote-http",
        "permanent: the bearer-token clients share the hardened HTTP builder",
    ),
    (
        "clyote-pubsub",
        "clyote-http",
        "permanent: the bearer-token clients share the hardened HTTP builder",
    ),
    (
        "clyote-iceberg",
        "clyote-formats",
        "permanent: publication encodes Iceberg metadata with the Parquet column typing clyote-formats owns",
    ),
    (
        "clyote-iceberg",
        "clyote-http",
        "permanent: the REST catalog client shares the hardened HTTP builder",
    ),
    (
        "clyote-iceberg",
        "clyote-object-store",
        "permanent: behind its object-store feature the catalog client reads table objects through the shared object store, and the Iceberg trait it implements for that store can only be implemented here",
    ),
    (
        "clyote-iceberg",
        "clyote-s3-client",
        "permanent: behind its sigv4 feature the catalog client signs its requests with the S3 client's SigV4 signer and credential chain",
    ),
    (
        "clyote-iceberg",
        "clyote-gcs",
        "permanent: behind its biglake feature the catalog client reads table objects through the GCS object store, and the Iceberg trait it implements for that store can only be implemented here",
    ),
    (
        "clyote-iceberg",
        "clyote-gcs-client",
        "permanent: behind its biglake feature the catalog client names the storage client port that the GCS object store is generic over",
    ),
    (
        "clyote-iceberg",
        "clyote-gcp-auth",
        "permanent: behind its biglake feature the catalog client authenticates with the shared ADC token provider",
    ),
    (
        "clyote-view",
        "clyote-formats",
        "permanent: the clyote-view family decodes committed objects with decode_committed_records",
    ),
    (
        "clyote-postgres",
        "clyote-gcp-auth",
        "opt-in: the gcp-iam feature obtains an Application Default Credentials token for database authentication",
    ),
    (
        "clyote-gcs-client",
        "clyote-gcp-auth",
        "permanent: the storage client builds its blocking runtime with the shared lazy runtime",
    ),
    (
        "clyote-gcs",
        "clyote-gcs-client",
        "permanent: the GCS object store is generic over the storage client port",
    ),
    (
        "clyote-secret-manager",
        "clyote-gcp-auth",
        "permanent: Secret Manager builds its blocking runtime with the shared lazy runtime",
    ),
    (
        "clyote-secret-manager",
        "clyote-gcs-client",
        "permanent: the credential rotation guard claims through the storage client port",
    ),
    (
        "clyote-pubsub",
        "clyote-gcp-auth",
        "permanent: the publisher authenticates with the shared ADC token provider",
    ),
    (
        "clyote-bigquery",
        "clyote-gcp-auth",
        "permanent: the REST client authenticates with the shared ADC token provider",
    ),
    (
        "clyote-bigquery",
        "clyote-gcs",
        "permanent: BigQuery control records live in the GCS control store, and the control bucket is a GCS bucket",
    ),
    (
        "clyote-sheets",
        "clyote-gcp-auth",
        "permanent: the source reads with the shared ADC token provider",
    ),
    (
        "clyote-bigquery",
        "clyote-gcs-client",
        "permanent: the BigQuery runtime opens its control store on the GCS client, as the GCS runtime does",
    ),
    (
        "clyote-databricks",
        "clyote-gcs",
        "permanent: the Databricks runtime keeps its run state in a GCS control bucket and checks the bucket name with the GCS rules",
    ),
    (
        "clyote-databricks",
        "clyote-gcs-client",
        "permanent: the Databricks runtime opens its control store on the GCS client",
    ),
];

/// Adapter-to-adapter edges that exist only in `[dev-dependencies]`: a test builds against another
/// adapter's parts or fixtures, which the product does not link.
const ALLOWED_DEV_EDGES: &[(&str, &str, &str)] = &[
    (
        "clyote-clickhouse",
        "clyote-http",
        "permanent: the ClickHouse live-server test builds the shared hardened HTTP client, as a run does",
    ),
    (
        "clyote-postgres",
        "clyote-object-store",
        "permanent: the server test of a control location in PostgreSQL opens the object store of a bucket with that store declared for its records, to prove what is deleted in both",
    ),
    (
        "clyote-sheets",
        "clyote-local",
        "permanent: the incremental run tests of the Sheets destination keep the cursor in a local directory, the control location its document declares, and open it through the shared local object store",
    ),
    (
        "clyote-pubsub",
        "clyote-local",
        "permanent: the incremental run tests of the Pub/Sub destination keep the cursor in a local directory, the control location its document declares, and open it through the shared local object store",
    ),
    (
        "clyote-kafka",
        "clyote-local",
        "permanent: the incremental run tests of the Kafka destination keep the cursor in a local directory, the control location its document declares, and open it through the shared local object store",
    ),
    (
        "clyote-clickhouse",
        "clyote-local",
        "permanent: the incremental run tests of the ClickHouse destination keep the cursor in a local directory, the control location its document declares, and open it through the shared local object store",
    ),
    (
        "clyote-duckdb",
        "clyote-formats",
        "permanent: the DuckDB tests read old-shaped and new-shaped Parquet files written by the shared sink, to run the SQL of the output contract page",
    ),
    (
        "clyote-s3",
        "clyote-formats",
        "permanent: the S3 emulator tests decode committed parts with the shared format readers",
    ),
    (
        "clyote-azure-blob",
        "clyote-formats",
        "permanent: the Blob emulator tests decode committed parts with the shared format readers",
    ),
    (
        "clyote-gcs",
        "clyote-formats",
        "permanent: the GCS tests encode and decode parts with the shared format writers",
    ),
    (
        "clyote-gcs",
        "clyote-gcp-auth",
        "permanent: the GCS emulator tests share the support file of the GCS client tests, which checks that the endpoint is a loopback address through the shared loopback check",
    ),
    (
        "clyote-postgres",
        "clyote-formats",
        "permanent: the PostgreSQL tests compare committed parts with the shared format readers",
    ),
];

/// Destination providers the core must never name. Adapters register them with
/// the core through the destination contract instead.
const DESTINATION_PROVIDER_NAMES: &[&str] = &["bigquery"];

/// Run, recovery, publication and Iceberg orchestration that the core and the destination
/// adapters own. The CLI calls their run entry points and never these directly. The last six names
/// are the transform key probe and the Iceberg policy. The transform key probe moved to
/// `clyote-transform-cli` with the transform; the guard scans `clyote-cli` only. `KNOWN_EXCEPTIONS` records
/// each remaining count, with step 5 as the step that moves it.
const CLI_FORBIDDEN_ORCHESTRATION: &[&str] = &[
    "reconcile_query_intent",
    "claim_job_id",
    "record_bigquery_query_",
    "recover_expired_run",
    "finish_failed_run",
    "materialize_run_manifest",
    "execute_and_commit_selected_streams",
    "execute_and_publish_selected_streams",
    "execute_or_resume_selected_streams",
    "prior_terminal",
    "ended_by_expiry",
    "declares_iceberg_table",
    "probe_key",
    "for n in 0..=MAX_FAILED_RUNS",
    "TargetKind::Iceberg",
];

/// Oversized files with their exact non-test line count and the unit that splits them.
/// Empty since the last one was split; the mechanism stays so a future
/// exception can be recorded (with its splitting unit) instead of raising the limit.
const SIZE_ALLOWLIST: &[(&str, usize, &str)] = &[];

/// Provider words the core never names outside test code. A word matches
/// whole tokens: any non-alphanumeric character splits tokens, so `cloud_run` is the phrase
/// `cloud run`. Lines are matched in lowercase.
const CORE_PROVIDER_WORDS: &[&str] = &[
    "bigquery",
    "biglake",
    "gcs",
    "s3",
    "duckdb",
    "postgres",
    "google",
    "vertex",
    "secret manager",
    "secretmanager",
    "cloud run",
    "iceberg",
    "pubsub",
    "pub sub",
];

/// Recorded core provider lines: (file, word, exact line count, unit that removes them).
const CORE_PROVIDER_ALLOWLIST: &[(&str, &str, usize, &str)] = &[
    (
        "core/core/src/destinations/reach.rs",
        "postgres",
        1,
        "follow-up: each database runtime gives its own host and port",
    ),
    (
        "core/core/src/lib.rs",
        "postgres",
        1,
        "core split: move provider-specific contracts",
    ),
    (
        "core/core/src/commit.rs",
        "gcs",
        4,
        "follow-up: reword comments and re-exports",
    ),
    (
        "core/core/src/commit/external.rs",
        "gcs",
        2,
        "follow-up: reword comment",
    ),
    (
        "core/core/src/commit/pointer.rs",
        "gcs",
        2,
        "permanent: serialized default; doc follow-up",
    ),
    (
        "core/core/src/commit/publish.rs",
        "gcs",
        1,
        "follow-up: reword comment",
    ),
    (
        "core/core/src/commit/schema_docs.rs",
        "gcs",
        2,
        "follow-up: reword comment",
    ),
    (
        "core/core/src/dedup.rs",
        "gcs",
        2,
        "follow-up: reword comment",
    ),
    (
        "core/core/src/destinations/objects.rs",
        "biglake",
        5,
        "18-6c permanent: document keys",
    ),
    (
        "core/core/src/destinations/objects.rs",
        "google",
        1,
        "18-6c permanent: document keys",
    ),
    (
        "core/core/src/destinations/objects.rs",
        "iceberg",
        5,
        "18-6c permanent: document keys",
    ),
    (
        "core/core/src/destinations/objects.rs",
        "gcs",
        1,
        "18-6c permanent: document keys",
    ),
    (
        "core/core/src/destinations/objects.rs",
        "s3",
        1,
        "18-6c permanent: document keys",
    ),
    (
        "core/core/src/destinations/table_format.rs",
        "iceberg",
        1,
        "18-6c permanent: document keys",
    ),
    (
        "core/core/src/egress.rs",
        "google",
        1,
        "permanent: the cloud metadata host name that no pipeline field may allow",
    ),
    ("core/core/src/execution/auth.rs", "s3", 1, "18-2c"),
    ("core/core/src/execution/auth/jwt.rs", "google", 1, "18-2c"),
    (
        "core/core/src/execution/auth/oauth.rs",
        "cloud run",
        1,
        "follow-up: reword comment",
    ),
    (
        "core/core/src/execution/auth/sigv4.rs",
        "s3",
        6,
        "permanent: sigv4 refuses service s3",
    ),
    (
        "core/core/src/execution/continuation.rs",
        "gcs",
        2,
        "follow-up: reword comment and message",
    ),
    (
        "core/core/src/execution/plan.rs",
        "cloud run",
        1,
        "follow-up: reword comment",
    ),
    (
        "core/core/src/execution/ports.rs",
        "gcs",
        1,
        "follow-up: reword comment",
    ),
    (
        "core/core/src/execution/stream_outputs.rs",
        "gcs",
        2,
        "follow-up: reword comment",
    ),
    (
        "core/core/src/load.rs",
        "gcs",
        1,
        "follow-up: reword comment",
    ),
    (
        "core/core/src/load/pipeline_document/stage.rs",
        "gcs",
        1,
        "follow-up: the refusal of a stage's own destination names the types; a destination flag for stages replaces the list",
    ),
    ("core/core/src/secrets.rs", "secret manager", 1, "18-2b"),
    (
        "core/core/src/transform/stage.rs",
        "gcs",
        1,
        "follow-up: a destination flag for stages replaces the list of types",
    ),
];

/// Owned rules and the one file that defines each. A
/// definition anywhere else fails, and a missing owner fails.
const OWNED_RULES: &[(&str, &str)] = &[
    ("enum WriteMode", "core/core/src/commit/pointer.rs"),
    ("enum SourceSyncMode", "core/core/src/commit/pointer.rs"),
    ("struct MetadataNames", "core/core/src/mapping/metadata.rs"),
    ("fn sha256_hex", "core/core/src/digest.rs"),
    ("fn is_sha256_hex", "core/core/src/digest.rs"),
    ("fn pointer_path", "core/core/src/commit/pointer.rs"),
    ("fn parse_iso_duration", "core/core/src/time.rs"),
    ("fn hardened_blocking_builder", "core/http/src/hardened.rs"),
    (
        "fn validate_external_record",
        "core/core/src/commit/external_record.rs",
    ),
];

/// Second definitions of owned rule names that remain: (pattern, file, exact count, unit).
const OWNED_RULE_LEFTOVERS: &[(&str, &str, usize, &str)] = &[
    (
        "fn pointer_path",
        "core/core/src/commit/object_revision/namespace.rs",
        1,
        "follow-up: rename, 18-9c owns pointer_path",
    ),
    (
        "fn sha256_hex",
        "core/core/src/execution/auth/sigv4.rs",
        1,
        "follow-up: call digest::sha256_hex, 18-10a owner",
    ),
    (
        "enum WriteMode",
        "providers/gcp/bigquery/src/bigquery_planner/plan.rs",
        1,
        "not a copy: a derived plan mode of five variants; config.rs already reuses commit::WriteMode",
    ),
];

/// Raw `Sha256::digest(` calls per file in non-test source, including provider code.
/// This ratchet stops new raw digests from appearing outside their recorded sites.
const RAW_DIGEST_SITES: &[(&str, usize)] = &[
    ("core/core/src/commit/archive.rs", 1),
    ("core/core/src/commit/continuation.rs", 1),
    ("core/core/src/commit/continuation/maintenance.rs", 2),
    ("core/core/src/commit/publish.rs", 1),
    ("core/core/src/commit/recovery.rs", 2),
    ("core/core/src/commit/repartition/resumable.rs", 2),
    ("core/core/src/commit/view_segments.rs", 1),
    ("core/core/src/digest.rs", 1),
    ("core/core/src/execution/auth/sigv4.rs", 1),
    ("core/core/src/execution/cursor.rs", 1),
    ("core/core/src/execution/pagination.rs", 1),
    ("core/core/src/execution/runner/read_window.rs", 1),
    ("core/core/src/template_engine/functions.rs", 4),
    ("adapters/duckdb/src/config.rs", 3),
    ("adapters/duckdb/src/control.rs", 1),
    ("adapters/duckdb/src/receipt.rs", 1),
    ("adapters/mssql/src/control.rs", 1),
    // The hash of the server certificate that SCRAM binds to: bytes, by the algorithm it is signed with.
    ("adapters/postgres/src/tls.rs", 1),
    ("adapters/snowflake/src/auth.rs", 1),
    ("cli/ops/src/commands/attachments.rs", 1),
    ("cli/ops/src/commands/repartition.rs", 2),
    ("core/runtime/src/progress.rs", 1),
    // The enrichment engine depends on third-party crates only, so it cannot call the core's digest
    // helper.
    ("engine/enrich/src/analysis.rs", 1),
    ("engine/enrich/src/cache.rs", 1),
    ("engine/enrich/src/digest.rs", 1),
    ("engine/enrich/src/executor.rs", 1),
    ("engine/enrich/src/executor/estimate.rs", 1),
    ("engine/enrich/src/model.rs", 1),
    ("engine/enrich/src/propose.rs", 3),
    ("engine/enrich/src/stats.rs", 1),
    (
        "providers/gcp/bigquery/src/bigquery_control/publication.rs",
        1,
    ),
    ("providers/gcp/bigquery/src/bigquery_planner/config.rs", 2),
    ("providers/gcp/bigquery/src/bigquery_publication.rs", 1),
    ("providers/gcp/bigquery/src/bigquery_publication/plan.rs", 1),
    ("providers/gcp/bigquery/src/bigquery_rest.rs", 1),
    ("providers/gcp/gcs/src/attachment_backup.rs", 2),
    (
        "providers/gcp/secret-manager/src/secret_manager/rotation.rs",
        1,
    ),
];

/// Destination type names that CLI logic may not spell as string literals.
const CLI_DESTINATION_TYPE_NAMES: &[&str] = &["gcs", "bigquery", "duckdb", "iceberg", "mysql"];

/// Recorded CLI type literals: (file, literal, exact count, unit that removes them).
const CLI_TYPE_LITERAL_ALLOWLIST: &[(&str, &str, usize, &str)] = &[
    (
        "cli/extract/src/commands/source.rs",
        "bigquery",
        1,
        "the registry of the source types this binary ships: the id of one",
    ),
    (
        "cli/extract/src/commands/source.rs",
        "duckdb",
        1,
        "the registry of the source types this binary ships: the id of one",
    ),
    (
        "cli/extract/src/commands/source.rs",
        "mysql",
        1,
        "the registry of the source types this binary ships: the id of one",
    ),
    (
        "cli/extract/src/commands/samples/derive.rs",
        "iceberg",
        2,
        "a key of the Pipeline document that a sample never keeps, not a destination type",
    ),
    (
        "cli/extract/src/commands/open.rs",
        "bigquery",
        1,
        "follow-up: let a destination type's runtime give the reason it takes no part in a repair",
    ),
];

/// Named constants and quoted literals that have one owner. A definition of one of them outside its owner
/// is a copy, and it fails unless `KNOWN_EXCEPTIONS` records it with the step that removes it. An owner of
/// `None` has no owner yet, so every definition is a copy. A pattern is a whole name (`const NAME`) or a
/// whole quoted literal.
const SINGLE_OWNER_PATTERNS: &[(&str, Option<&str>)] = &[
    (
        "const MAX_OBJECT_BYTES",
        Some("core/core/src/commit/port.rs"),
    ),
    (
        "const MAX_OBJECT_RECORDS",
        Some("core/core/src/commit/port.rs"),
    ),
    ("const DECODE_MEMORY_BYTES", None),
    (
        "const RAW_ID_COLUMN",
        Some("core/core/src/output_contract.rs"),
    ),
    ("const RESERVED_PREFIX", None),
    (
        "\"_clyote_raw_id\"",
        Some("core/core/src/output_contract.rs"),
    ),
    ("\"_clyote_\"", Some("core/core/src/output_contract.rs")),
    (
        "\"bigquery-commits\"",
        Some("providers/gcp/bigquery/src/bigquery_control/mod.rs"),
    ),
    ("\"duckdb-commits\"", Some("adapters/duckdb/src/lib.rs")),
    (
        "\"postgres-commits\"",
        Some("adapters/postgres/src/destination/config.rs"),
    ),
];

const SINGLE_OWNER_RULE: &str = "single owner";

/// The owner of Clyote's SHA-256 digests. It may start a streaming digest; every other production call of
/// `Sha256::new()` is a recorded site in `KNOWN_EXCEPTIONS`.
const DIGEST_OWNER: &str = "core/core/src/digest.rs";

const STREAMING_DIGEST_RULE: &str = "streaming digest";
const NEUTRAL_PROVIDER_RULE: &str = "neutral provider";
const CLI_ORCHESTRATION_RULE: &str = "cli orchestration";
const STREAMING_DIGEST_REASON: &str =
    "a streaming digest outside the owner; digest.rs has only one-shot helpers";
const STREAMING_DIGEST_STEP: &str = "after step 9 (not in the plan)";

/// The recorded exceptions of the rules the crate-boundaries plan added, in one table:
/// (rule, file, pattern, exact count, reason, the step that removes it). A recorded count must match the
/// measured count, so an exception that goes away must also leave this table.
const KNOWN_EXCEPTIONS: &[(&str, &str, &str, usize, &str, &str)] = &[
    (
        SINGLE_OWNER_RULE,
        "core/runtime/src/events.rs",
        "const DECODE_MEMORY_BYTES",
        1,
        "other value than what decodes a stage's input (128 MiB here, 512 MiB in core commit/port.rs); unifying changes behavior",
        "owner decision",
    ),
    (
        SINGLE_OWNER_RULE,
        "core/runtime/src/composition.rs",
        "\"bigquery-commits\"",
        1,
        "not-compiled declaration: names the prefix when the adapter is absent, so it cannot import it",
        "permanent",
    ),
    (
        SINGLE_OWNER_RULE,
        "core/runtime/src/composition.rs",
        "\"duckdb-commits\"",
        1,
        "not-compiled declaration: names the prefix when the adapter is absent, so it cannot import it",
        "permanent",
    ),
    (
        SINGLE_OWNER_RULE,
        "core/runtime/src/composition.rs",
        "\"postgres-commits\"",
        1,
        "not-compiled declaration: names the prefix when the adapter is absent, so it cannot import it",
        "permanent",
    ),
    (
        SINGLE_OWNER_RULE,
        "core/core/src/commit/hidden_area.rs",
        "\"bigquery-commits\"",
        1,
        "reserved logical control root for existing terminal records",
        "44-9",
    ),
    (
        SINGLE_OWNER_RULE,
        "core/core/src/commit/hidden_area.rs",
        "\"duckdb-commits\"",
        1,
        "reserved logical control root for existing terminal records",
        "44-9",
    ),
    (
        NEUTRAL_PROVIDER_RULE,
        "core/core/src/commit/hidden_area.rs",
        "bigquery",
        1,
        "reserved logical control root for existing terminal records",
        "44-9",
    ),
    (
        NEUTRAL_PROVIDER_RULE,
        "core/core/src/commit/hidden_area.rs",
        "duckdb",
        1,
        "reserved logical control root for existing terminal records",
        "44-9",
    ),
    (
        STREAMING_DIGEST_RULE,
        "core/runtime/src/derived/output.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "core/runtime/src/derived/sink.rs",
        "Sha256::new()",
        2,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "adapters/clickhouse/src/config.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "adapters/clickhouse/src/control.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "adapters/redshift/src/planner.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/aws/s3-client/src/client.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/aws/s3-client/src/generation.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/aws/s3-client/src/sigv4.rs",
        "Sha256::new()",
        3,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "core/core/src/attachments.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "core/core/src/commit/object_revision.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "adapters/duckdb/src/staging.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/gcp/bigquery/src/bigquery_planner/plan.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/gcp/bigquery/src/bigquery_planner/table.rs",
        "Sha256::new()",
        5,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/gcp/bigquery/src/bigquery_rest.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/gcp/gcs/src/binary_transfer.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "adapters/local/src/lib.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/gcp/gcs-client/src/google.rs",
        "Sha256::new()",
        3,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "dev/tools/clyote-ci/src/provider_conformance.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "core/runtime/src/iceberg_publication/catalog.rs",
        "declares_iceberg_table",
        1,
        "the Iceberg publication decides from the destination's Iceberg declaration",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "core/runtime/src/iceberg_publication/maintain.rs",
        "declares_iceberg_table",
        1,
        "the Iceberg publication decides from the destination's Iceberg declaration",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "core/runtime/src/iceberg_publication/prerun.rs",
        "declares_iceberg_table",
        1,
        "the Iceberg publication decides from the destination's Iceberg declaration",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "core/runtime/src/iceberg_publication/publish.rs",
        "declares_iceberg_table",
        1,
        "the Iceberg publication decides from the destination's Iceberg declaration",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "core/runtime/src/derived/publication.rs",
        "declares_iceberg_table",
        1,
        "the derived-output publication retries only an output whose destination declares an Iceberg table",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "core/runtime/src/derived/run_key.rs",
        "ended_by_expiry",
        2,
        "the derived-output key probe moved here from clyote-transform-cli with the stage; it reads the run's terminal state",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "core/runtime/src/derived/run_key.rs",
        "prior_terminal",
        2,
        "the derived-output key probe asks the store for the prior terminal state of an output run",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "core/runtime/src/derived/run.rs",
        "probe_key",
        3,
        "the derived-output key probe moved here from clyote-transform-cli with the stage, and counts the outputs left to write",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "core/runtime/src/derived/run_key.rs",
        "for n in 0..=MAX_FAILED_RUNS",
        1,
        "the derived-output key probe walks past the failed runs of a window",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "core/runtime/src/object.rs",
        "declares_iceberg_table",
        1,
        "the object runtime routes a destination that declares an Iceberg table",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "core/runtime/src/derived/run_key.rs",
        "probe_key",
        1,
        "the runtime owns the derived-output key probe",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "core/runtime/src/derived/target.rs",
        "declares_iceberg_table",
        1,
        "the runtime checks the derived target's table declaration",
        "step 5",
    ),
];

/// One hit per streaming digest constructor on the line. A comment line spells nothing.
fn streaming_digest_hits(line: &str) -> Vec<&'static str> {
    if line.trim_start().starts_with("//") {
        return Vec::new();
    }
    vec!["Sha256::new()"; line.matches("Sha256::new()").count()]
}

/// The recorded exceptions of one rule as ratchet records, keyed by `file (pattern)`.
fn recorded_exceptions(rule: &str) -> Vec<(String, usize, &'static str)> {
    KNOWN_EXCEPTIONS
        .iter()
        .filter(|row| row.0 == rule)
        .map(|(_, file, pattern, count, _, step)| (format!("{file} ({pattern})"), *count, *step))
        .collect()
}

#[derive(Clone)]
struct Member {
    name: String,
    /// The member's path in the workspace manifest, relative to the workspace root.
    path: String,
    dir: PathBuf,
    dependencies: BTreeSet<String>,
    /// Dev-dependencies build with the crate's tests. The transform rules count them.
    dev_dependencies: BTreeSet<String>,
    manifest: String,
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("cli/extract lives two levels below the workspace root")
        .to_path_buf()
}

/// Member paths from `[workspace] members = [...]`, which may span several lines.
fn workspace_member_paths(manifest: &str) -> Vec<String> {
    let start = manifest
        .find("members")
        .expect("workspace members declaration");
    let open = start + manifest[start..].find('[').expect("members list");
    let close = open + manifest[open..].find(']').expect("closed members list");
    manifest[open + 1..close]
        .split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_owned)
        .collect()
}

fn unquote(value: &str) -> &str {
    value
        .split('#')
        .next()
        .unwrap_or("")
        .trim()
        .trim_matches('"')
}

/// Package name and normal/build dependency names (after `package = "..."` renames) of
/// one crate manifest, including `[dependencies.x]` tables and target-specific sections.
fn crate_dependencies(manifest: &str) -> (String, BTreeSet<String>) {
    dependencies_of(manifest, false)
}

/// The dev-dependency names of one manifest, with the same renames and table forms as
/// [`crate_dependencies`].
fn crate_dev_dependencies(manifest: &str) -> BTreeSet<String> {
    dependencies_of(manifest, true).1
}

/// The package name and the names of either the normal and build dependencies (`dev` false) or the
/// dev-dependencies (`dev` true).
fn dependencies_of(manifest: &str, dev: bool) -> (String, BTreeSet<String>) {
    let mut name = None;
    let mut dependencies = BTreeSet::new();
    let mut section = String::new();
    let mut table_dependency: Option<String> = None;
    let selected = |section: &str| {
        section.contains("dev-dependencies") == dev
            && (section.ends_with("dependencies]") || section.ends_with("build-dependencies]"))
    };
    for line in manifest.lines().map(str::trim) {
        if line.starts_with('[') {
            section = line.to_owned();
            table_dependency = None;
            let inner = line.trim_matches(['[', ']']);
            if let Some((prefix, dependency)) = inner.rsplit_once('.')
                && prefix.ends_with("dependencies")
                && prefix.contains("dev-dependencies") == dev
            {
                table_dependency = Some(dependency.trim_matches('"').to_owned());
                dependencies.insert(dependency.trim_matches('"').to_owned());
            }
            continue;
        }
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if section == "[package]" && key == "name" {
            name = Some(unquote(value).to_owned());
        } else if let Some(dependency) = &table_dependency {
            if key == "package" {
                dependencies.remove(dependency);
                dependencies.insert(unquote(value).to_owned());
                table_dependency = Some(unquote(value).to_owned());
            }
        } else if selected(&section) {
            let renamed = value.split("package").nth(1).and_then(|rest| {
                let rest = rest.trim_start().strip_prefix('=')?;
                rest.split('"').nth(1).map(str::to_owned)
            });
            dependencies
                .insert(renamed.unwrap_or_else(|| key.split('.').next().unwrap().to_owned()));
        }
    }
    (name.expect("package name"), dependencies)
}

fn members() -> Vec<Member> {
    let root = workspace_root();
    let manifest = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    workspace_member_paths(&manifest)
        .into_iter()
        .map(|path| {
            let dir = root.join(&path);
            let manifest = fs::read_to_string(dir.join("Cargo.toml")).unwrap();
            let (name, dependencies) = crate_dependencies(&manifest);
            Member {
                name,
                path,
                dir,
                dependencies,
                dev_dependencies: crate_dev_dependencies(&manifest),
                manifest,
            }
        })
        .collect()
}

fn graph(members: &[Member]) -> BTreeMap<String, BTreeSet<String>> {
    members
        .iter()
        .map(|member| (member.name.clone(), member.dependencies.clone()))
        .collect()
}

/// The graph the transform rules read: normal and dev-dependencies together. A dev-dependency builds with
/// the crate's tests, so it reaches a transform crate as surely as a normal one.
fn transform_graph(members: &[Member]) -> BTreeMap<String, BTreeSet<String>> {
    members
        .iter()
        .map(|member| {
            let all = member
                .dependencies
                .union(&member.dev_dependencies)
                .cloned()
                .collect();
            (member.name.clone(), all)
        })
        .collect()
}

fn allowed_edge(from: &str, to: &str) -> bool {
    ALLOWED_EDGES
        .iter()
        .any(|(allowed_from, allowed_to, _)| *allowed_from == from && *allowed_to == to)
}

fn is_io_sdk(dependency: &str) -> bool {
    IO_SDK_PREFIXES.iter().any(|prefix| {
        dependency == prefix.trim_end_matches(['-', '_'])
            || (prefix.ends_with(['-', '_']) && dependency.starts_with(prefix))
            || dependency
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with(['-', '_']))
    })
}

/// Whether `name` is a library that depends on third-party crates only: a transform crate or an
/// enrichment engine.
fn is_engine(name: &str) -> bool {
    CLYOTE_TRANSFORM_ENGINES.contains(&name) || CLYOTE_ENRICH_ENGINES.contains(&name)
}

/// Edges that break the transform rules, as `from -> to`: core or an adapter depending on a
/// transform or enrichment engine, and an engine depending on any workspace crate.
fn transform_edge_violations(graph: &BTreeMap<String, BTreeSet<String>>) -> Vec<String> {
    let mut violations = Vec::new();
    for (name, dependencies) in graph {
        for dependency in dependencies.iter().filter(|dep| graph.contains_key(*dep)) {
            let core_or_adapter_to_transform =
                (name == CORE || ADAPTERS.contains(&name.as_str())) && is_engine(dependency);
            let transform_to_member = is_engine(name);
            if core_or_adapter_to_transform || transform_to_member {
                violations.push(format!("{name} -> {dependency}"));
            }
        }
    }
    violations
}

/// What one dependency declaration says: whether it is optional, whether it takes the dependency's
/// default features, and which features it names.
#[derive(Clone, Debug, PartialEq, Eq)]
struct DependencySpec {
    optional: bool,
    default_features: bool,
    features: Vec<String>,
}

/// The normal and build dependencies of one manifest with their declarations (`dev` false), or its
/// dev-dependencies (`dev` true): inline tables, plain versions and `[dependencies.name]` tables.
/// Renames (`package = "..."`) key the dependency by its package name.
fn dependency_specs(manifest: &str, dev: bool) -> BTreeMap<String, DependencySpec> {
    let mut specs: BTreeMap<String, DependencySpec> = BTreeMap::new();
    let mut table: Option<String> = None;
    let mut in_dependencies = false;
    let fresh = || DependencySpec {
        optional: false,
        default_features: true,
        features: Vec::new(),
    };
    let apply = |spec: &mut DependencySpec, key: &str, value: &str| match key {
        "optional" => spec.optional = value.trim() == "true",
        "default-features" | "default_features" => spec.default_features = value.trim() != "false",
        "features" => spec.features = quoted_items(value),
        _ => {}
    };
    for line in manifest.lines().map(str::trim) {
        if line.starts_with('[') {
            let inner = line.trim_matches(['[', ']']);
            table = None;
            in_dependencies = false;
            if let Some((prefix, name)) = inner.rsplit_once('.')
                && prefix.ends_with("dependencies")
                && prefix.contains("dev-dependencies") == dev
            {
                let name = name.trim_matches('"').to_owned();
                specs.entry(name.clone()).or_insert_with(fresh);
                table = Some(name);
            } else if inner.ends_with("dependencies") && inner.contains("dev-dependencies") == dev {
                in_dependencies = true;
            }
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let (key, value) = (key.trim(), value.trim());
        if let Some(name) = &table {
            if key == "package" {
                let renamed = unquote(value).to_owned();
                if let Some(spec) = specs.remove(name) {
                    specs.insert(renamed.clone(), spec);
                }
                table = Some(renamed);
            } else if let Some(spec) = specs.get_mut(name) {
                apply(spec, key, value);
            }
        } else if in_dependencies {
            let mut spec = fresh();
            let name = key.split('.').next().unwrap_or(key).to_owned();
            // `name.workspace = true` and `name = { ... }` carry their fields in the value.
            let fields = value.trim_matches(['{', '}']);
            let mut renamed = None;
            for field in split_top_level(fields) {
                if let Some((field_key, field_value)) = field.split_once('=') {
                    let (field_key, field_value) = (field_key.trim(), field_value.trim());
                    if field_key == "package" {
                        renamed = Some(unquote(field_value).to_owned());
                    }
                    apply(&mut spec, field_key, field_value);
                }
            }
            specs.insert(renamed.unwrap_or(name), spec);
        }
    }
    specs
}

/// The quoted strings of a TOML array text such as `["a", "b"]`.
fn quoted_items(text: &str) -> Vec<String> {
    text.split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_owned)
        .collect()
}

/// Splits an inline table's fields on the commas outside brackets and quotes.
fn split_top_level(text: &str) -> Vec<&str> {
    let (mut parts, mut depth, mut quoted, mut start) = (Vec::new(), 0_i32, false, 0);
    for (index, character) in text.char_indices() {
        match character {
            '"' => quoted = !quoted,
            '[' | '{' if !quoted => depth += 1,
            ']' | '}' if !quoted => depth -= 1,
            ',' if !quoted && depth == 0 => {
                parts.push(&text[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    parts.push(&text[start..]);
    parts
}

/// The `[features]` table of a manifest: feature name to its entries. An array may span lines.
fn feature_table(manifest: &str) -> BTreeMap<String, Vec<String>> {
    let mut table = BTreeMap::new();
    let mut in_features = false;
    let mut open: Option<(String, String)> = None;
    for line in manifest.lines().map(str::trim) {
        if let Some((name, text)) = open.as_mut() {
            text.push_str(line);
            if line.contains(']') {
                table.insert(name.clone(), quoted_items(text));
                open = None;
            }
            continue;
        }
        if line.starts_with('[') {
            in_features = line == "[features]";
            continue;
        }
        if !in_features || line.starts_with('#') {
            continue;
        }
        if let Some((name, value)) = line.split_once('=') {
            let (name, value) = (name.trim().to_owned(), value.trim());
            if value.contains(']') {
                table.insert(name, quoted_items(value));
            } else {
                open = Some((name, value.to_owned()));
            }
        }
    }
    table
}

/// The features reachable from `initial` by following entries that name another feature of the
/// same crate. `dep:` entries and cross-crate `crate/feature` (or `crate?/feature`) entries name no
/// local feature and are ignored.
fn feature_closure(table: &BTreeMap<String, Vec<String>>, initial: &[String]) -> BTreeSet<String> {
    let mut seen = BTreeSet::new();
    let mut stack: Vec<String> = initial.to_vec();
    while let Some(feature) = stack.pop() {
        if !seen.insert(feature.clone()) {
            continue;
        }
        for entry in table.get(&feature).into_iter().flatten() {
            if entry.starts_with("dep:") || entry.contains('/') || entry.contains('?') {
                continue;
            }
            stack.push(entry.clone());
        }
    }
    seen
}

/// The libraries of the command surfaces compile every opt-in adapter out by default, and no default
/// feature pulls another adapter's feature. Before this guard, adding `bigquery` to `default`, or
/// `dep:clyote-bigquery` to `gcs`, passed every other architecture test. The `clyote` executable
/// holds every adapter but DuckDB, which the release adds (deploy/build-binaries.sh), and never the
/// crash points of the tests.
#[test]
fn extract_and_load_defaults_keep_opt_in_adapters_off() {
    let members = members();
    let opt_in = [
        "bigquery",
        "databricks",
        "postgres",
        "sheets",
        "pubsub",
        "kafka",
        "duckdb",
        "postgres-destination",
        "mssql",
        "mysql",
        "view",
        "files",
        "events",
        "iceberg",
        "iceberg-rest",
        "biglake",
        "azure",
        "s3",
        "redshift",
        "snowflake",
        "clickhouse",
    ];
    // What the `clyote` executable leaves to a feature: DuckDB, whose C++ a build has to link, and
    // what exists for tests only. `local` is DuckDB under another name.
    let left_out_of_clyote = ["duckdb", "local", "crash-points"];
    for (name, expected) in [
        (
            "clyote",
            &[
                "aws-secrets",
                "azure",
                "biglake",
                "bigquery",
                "clickhouse",
                "databricks",
                "events",
                "files",
                "full",
                "gcs",
                "grpc",
                "http",
                "iceberg",
                "iceberg-rest",
                "kafka",
                "localfs",
                "mssql",
                "mysql",
                "ops-http",
                "otel-otlp",
                "postgres",
                "postgres-destination",
                "postgres-iam",
                "protobuf",
                "pubsub",
                "redshift",
                "s3",
                "secrets",
                "sheets",
                "snowflake",
                "view",
            ][..],
        ),
        (
            "clyote-extract",
            &["gcs", "http", "localfs", "otel-otlp", "secrets"][..],
        ),
        ("clyote-ops", &["gcs", "local", "otel-otlp"][..]),
        ("clyote-transform-cli", &["otel-otlp"][..]),
        ("clyote-enrich-cli", &["otel-otlp"][..]),
        ("clyote-mcp", &["otel-otlp"][..]),
    ] {
        let member = members
            .iter()
            .find(|member| member.name == name)
            .unwrap_or_else(|| panic!("{name} is a workspace member"));
        let table = feature_table(&member.manifest);
        let mut default = table.get("default").cloned().unwrap_or_default();
        default.sort();
        assert_eq!(
            default, expected,
            "{name}: the default build must stay the minimal one; an opt-in adapter belongs behind its feature"
        );
        let closure = feature_closure(&table, &default);
        let opt_in: Vec<&str> = if name == "clyote" {
            left_out_of_clyote.to_vec()
        } else {
            opt_in.to_vec()
        };
        for feature in &opt_in {
            assert!(
                !closure.contains(*feature),
                "{name}: the default build reaches `{feature}`, an opt-in adapter"
            );
        }
        for feature in &default {
            let entries = table.get(feature).cloned().unwrap_or_default();
            // An adapter the executable ships is a default feature of its own, never a part of
            // another one.
            for off in &opt_in {
                assert!(
                    !entries.contains(&(*off).to_owned()),
                    "{name}: default feature `{feature}` pulls `{off}`"
                );
            }
        }
        if name == "clyote" {
            // Every other feature is in the default build: a new adapter has to be added to it, or
            // be named above as left out.
            for feature in table.keys().filter(|feature| *feature != "default") {
                assert!(
                    closure.contains(feature)
                        || left_out_of_clyote.contains(&feature.as_str())
                        || ["cloud-control", "gcp", "otel"].contains(&feature.as_str()),
                    "clyote: the default build leaves `{feature}` out"
                );
            }
        }
        if !matches!(name, "clyote-extract" | "clyote-ops") {
            continue;
        }
        let specs = dependency_specs(&member.manifest, false);
        for dependency in [
            "clyote-bigquery",
            "clyote-databricks",
            "clyote-postgres",
            "clyote-sheets",
            "clyote-duckdb",
            "clyote-clickhouse",
            "clyote-mssql",
            "clyote-mysql",
            "clyote-kafka",
            "clyote-view",
            "clyote-local",
            "clyote-gcs",
            "clyote-azure-blob",
            "clyote-s3",
            "clyote-redshift",
            "clyote-http",
            "clyote-formats",
        ] {
            if let Some(spec) = specs.get(dependency) {
                assert!(
                    spec.optional,
                    "{name}: {dependency} must stay optional so a feature selects it"
                );
            }
        }
    }
}

/// Every crate that names `rustls` takes the workspace declaration, which turns on
/// `prefer-post-quantum`, so that every build that links TLS offers the hybrid X25519MLKEM768 key
/// exchange first. `dev/scripts/check-features.sh` proves the same on the resolved tree of each
/// shipped binary.
#[test]
fn rustls_is_declared_once_with_the_post_quantum_preference_and_inherited_everywhere() {
    let root = workspace_root();
    let manifest = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    let declaration = manifest
        .lines()
        .find(|line| line.trim_start().starts_with("rustls ="))
        .expect("the workspace declares rustls");
    assert!(
        declaration.contains("prefer-post-quantum"),
        "the workspace rustls must name `prefer-post-quantum`: {declaration}"
    );
    assert!(
        !declaration.contains("default-features = false"),
        "the workspace rustls keeps its default features: {declaration}"
    );
    let mut users = BTreeSet::new();
    for member in members() {
        for line in member.manifest.lines().map(str::trim) {
            let key = line.split(['=', '.', ' ']).next().unwrap_or_default();
            if key != "rustls" {
                continue;
            }
            users.insert(member.name.clone());
            assert!(
                line.contains("workspace = true") || line.contains(".workspace = true"),
                "{}: rustls must be `rustls.workspace = true`, not its own declaration: {line}",
                member.name
            );
            assert!(
                !line.contains("default-features"),
                "{}: rustls may not change its default features: {line}",
                member.name
            );
        }
    }
    // The crates that build a TLS client reach rustls through reqwest, which turns its features
    // off, so each names the workspace declaration itself.
    for required in [
        "clyote-http",
        "clyote-gcp-auth",
        "clyote-postgres",
        "clyote-runtime",
        "clyote-extract",
    ] {
        assert!(users.contains(required), "{required} must name rustls");
    }
    let members = members();
    let runtime = members
        .iter()
        .find(|member| member.name == "clyote-runtime")
        .unwrap();
    let table = feature_table(&runtime.manifest);
    let otlp = table.get("otel-otlp").expect("otel-otlp is a feature");
    for dependency in ["dep:reqwest", "dep:rustls"] {
        assert!(
            otlp.contains(&dependency.to_owned()),
            "otel-otlp must name {dependency}: it is the HTTPS backend of the exporter"
        );
    }
}

/// A Sheets-only build needs the cloud secret backend but not the GCS destination or its control
/// client. Before this guard, `sheets` enabled `gcp`, which pulled both GCS crates.
#[test]
fn sheets_does_not_link_the_gcs_destination() {
    let members = members();
    let member = members
        .iter()
        .find(|member| member.name == "clyote-extract")
        .expect("clyote-extract is a workspace member");
    let table = feature_table(&member.manifest);
    let sheets = table.get("sheets").cloned().expect("sheets is a feature");
    let closure = feature_closure(&table, &sheets);
    for off in ["gcp", "gcs", "bigquery", "iceberg", "events"] {
        assert!(
            !closure.contains(off),
            "sheets reaches `{off}`, which brings the GCS destination or another adapter"
        );
    }
    for feature in ["sheets", "secrets"] {
        let entries = table.get(feature).cloned().unwrap_or_default();
        for dependency in ["dep:clyote-gcs", "dep:clyote-gcs-client"] {
            assert!(
                !entries.contains(&dependency.to_owned()),
                "{feature} names {dependency}; the Sheets source needs neither"
            );
        }
    }
}

/// Every crate the member `root` reaches with all of its features on, following the dependency
/// declarations the way Cargo resolves them.
fn reached_with_features(members: &[Member], root: &str) -> BTreeSet<String> {
    reached_with_features_excluding(members, root, &[])
}

/// Every crate `root` reaches across all non-excluded features (and non-optional dependencies). When
/// `excluded_features` is empty, every optional dependency and declared feature on `root` is enabled;
/// otherwise, excluded top-level features (and `dep:`-gated optional dependencies enabled only by
/// them) stay off while every other feature and implicit optional feature on `root` is enabled.
fn reached_with_features_excluding(
    members: &[Member],
    root: &str,
    excluded_features: &[&str],
) -> BTreeSet<String> {
    struct Walk<'a> {
        members: &'a [Member],
        excluded_features: &'a [&'a str],
        reached: BTreeSet<String>,
        enabled: BTreeSet<(String, String)>,
        active: BTreeSet<String>,
        edges: BTreeSet<(String, String)>,
        weak_features: BTreeSet<(String, String, String)>,
    }
    impl Walk<'_> {
        fn member(&self, name: &str) -> Option<&Member> {
            self.members.iter().find(|member| member.name == name)
        }

        fn activate(&mut self, name: &str, root: bool) {
            if !self.active.insert(name.to_owned()) {
                return;
            }
            let Some(member) = self.member(name) else {
                return;
            };
            let manifest = member.manifest.clone();
            let mut specs = dependency_specs(&manifest, false);
            if root {
                specs.extend(dependency_specs(&manifest, true));
            }
            let table = if root {
                Some(feature_table(&manifest))
            } else {
                None
            };
            let explicit_dep_mentions: BTreeSet<&str> = table
                .iter()
                .flat_map(|t| t.values().flatten())
                .filter_map(|entry| entry.strip_prefix("dep:"))
                .collect();
            for (dependency, spec) in &specs {
                let activate_optional = root
                    && spec.optional
                    && (self.excluded_features.is_empty()
                        || (!explicit_dep_mentions.contains(dependency.as_str())
                            && !self.excluded_features.contains(&dependency.as_str())));
                if !spec.optional || activate_optional {
                    self.edge(name, dependency, spec);
                }
            }
            if let Some(table) = table {
                if !self.excluded_features.contains(&"default") {
                    self.enable(name, "default");
                }
                for feature in table.keys() {
                    if !self.excluded_features.contains(&feature.as_str()) {
                        self.enable(name, feature);
                    }
                }
            }
        }

        fn edge(&mut self, owner: &str, dependency: &str, spec: &DependencySpec) {
            self.edges.insert((owner.to_owned(), dependency.to_owned()));
            self.reached.insert(dependency.to_owned());
            if self.member(dependency).is_none() {
                return;
            }
            self.activate(dependency, false);
            if spec.default_features {
                self.enable(dependency, "default");
            }
            for feature in &spec.features {
                self.enable(dependency, feature);
            }
            let pending: Vec<_> = self
                .weak_features
                .iter()
                .filter(|(from, to, _)| from == owner && to == dependency)
                .cloned()
                .collect();
            for entry in pending {
                self.weak_features.remove(&entry);
                self.enable(dependency, &entry.2);
            }
        }

        fn enable(&mut self, name: &str, feature: &str) {
            if !self.enabled.insert((name.to_owned(), feature.to_owned())) {
                return;
            }
            let Some(member) = self.member(name) else {
                return;
            };
            let manifest = member.manifest.clone();
            let table = feature_table(&manifest);
            let specs = dependency_specs(&manifest, false);
            let entries = table.get(feature).cloned().unwrap_or_else(|| {
                // An optional dependency without a `dep:` mention is its own implicit feature.
                if specs.get(feature).is_some_and(|spec| spec.optional) {
                    vec![format!("dep:{feature}")]
                } else {
                    Vec::new()
                }
            });
            for entry in entries {
                if let Some(dependency) = entry.strip_prefix("dep:") {
                    if let Some(spec) = specs.get(dependency) {
                        self.edge(name, dependency, spec);
                    }
                } else if let Some((dependency, dependency_feature)) = entry.split_once('/') {
                    let weak = dependency.ends_with('?');
                    let dependency = dependency.trim_end_matches('?');
                    if weak
                        && !self
                            .edges
                            .contains(&(name.to_owned(), dependency.to_owned()))
                    {
                        // Cargo's dep?/feature only forwards a feature after this owner enables dep.
                        self.weak_features.insert((
                            name.to_owned(),
                            dependency.to_owned(),
                            dependency_feature.to_owned(),
                        ));
                        continue;
                    }
                    if let Some(spec) = specs.get(dependency) {
                        self.edge(name, dependency, spec);
                        self.enable(dependency, dependency_feature);
                    }
                } else {
                    self.enable(name, &entry);
                }
            }
        }
    }
    let mut walk = Walk {
        members,
        excluded_features,
        reached: BTreeSet::new(),
        enabled: BTreeSet::new(),
        active: BTreeSet::new(),
        edges: BTreeSet::new(),
        weak_features: BTreeSet::new(),
    };
    walk.activate(root, true);
    walk.reached
}

/// What the extract-and-load roots reach that they must not: `clyote-transform`, `clyote-transform-cli`, a Clyote Enrich crate
/// or a DataFusion crate, through any dependency of any feature set. The manifests list every optional dependency,
/// so the closure over them covers every feature set.
fn extract_load_violations(members: &[Member]) -> Vec<String> {
    let graph = transform_graph(members);
    let mut violations = Vec::new();
    for root in EXTRACT_LOAD_ROOTS {
        let mut reached = BTreeSet::new();
        let mut pending = vec![(*root).to_owned()];
        while let Some(current) = pending.pop() {
            for dependency in graph.get(&current).into_iter().flatten() {
                if reached.insert(dependency.clone()) {
                    pending.push(dependency.clone());
                }
            }
        }
        violations.extend(
            reached
                .iter()
                .filter(|name| {
                    CLYOTE_TRANSFORM_ENGINES.contains(&name.as_str())
                        || name.as_str() == CLYOTE_TRANSFORM_CLI
                        || CLYOTE_ENRICH_CRATES.contains(&name.as_str())
                        || name.starts_with(SQL_ENGINE_PREFIX)
                })
                .map(|name| format!("{root} -> {name}")),
        );
    }
    violations
}

/// What `root` reaches that it must not: `forbidden` (and optionally `datafusion*`) under any
/// feature set, and [`HTTP_CRATE`] outside [`HTTP_ALLOWED_FEATURES`].
fn gated_dependency_violations(
    members: &[Member],
    root: &str,
    forbidden: &[&str],
    forbid_sql_engine: bool,
    http_features: &[&str],
) -> Vec<String> {
    let mut violations: Vec<String> = reached_with_features(members, root)
        .into_iter()
        .filter(|name| {
            forbidden.contains(&name.as_str())
                || (forbid_sql_engine && name.starts_with(SQL_ENGINE_PREFIX))
        })
        .map(|name| format!("{root} -> {name}"))
        .collect();
    if reached_with_features_excluding(members, root, http_features).contains(HTTP_CRATE) {
        violations.push(format!("{root} -> {HTTP_CRATE}"));
    }
    violations.sort();
    violations.dedup();
    violations
}

/// What the transform tool reaches that it must not: [`CLYOTE_TRANSFORM_CLI_FORBIDDEN`] under any feature
/// set, or [`HTTP_CRATE`] outside [`HTTP_ALLOWED_FEATURES`].
fn clyote_transform_cli_violations(members: &[Member]) -> Vec<String> {
    gated_dependency_violations(
        members,
        CLYOTE_TRANSFORM_CLI,
        CLYOTE_TRANSFORM_CLI_FORBIDDEN,
        false,
        CLYOTE_TRANSFORM_CLI_HTTP_FEATURES,
    )
}

/// What the enrichment tool reaches that it must not: [`CLYOTE_ENRICH_CLI_FORBIDDEN`] or a SQL engine
/// (`datafusion*`), under any feature set.
fn clyote_enrich_cli_violations(members: &[Member]) -> Vec<String> {
    let mut violations: Vec<String> = reached_with_features(members, CLYOTE_ENRICH_CLI)
        .into_iter()
        .filter(|name| {
            CLYOTE_ENRICH_CLI_FORBIDDEN.contains(&name.as_str())
                || name.starts_with(SQL_ENGINE_PREFIX)
        })
        .map(|name| format!("{CLYOTE_ENRICH_CLI} -> {name}"))
        .collect();
    violations.sort();
    violations
}

/// What the shared runtime reaches that it must not: [`RUNTIME_FORBIDDEN`] or `datafusion*` under
/// any feature set, or [`HTTP_CRATE`] outside [`HTTP_ALLOWED_FEATURES`].
fn runtime_violations(members: &[Member]) -> Vec<String> {
    gated_dependency_violations(
        members,
        RUNTIME,
        RUNTIME_FORBIDDEN,
        true,
        HTTP_ALLOWED_FEATURES,
    )
}

/// Lines of production code: everything except `#[cfg(test)] mod tests` blocks. An
/// out-of-line `mod tests;` removes only its declaration; an inline block is skipped
/// through its matching closing brace.
/// The crates `root` reaches through the normal, build and dev dependencies of the workspace members.
fn reached_through_every_dependency(members: &[Member], root: &str) -> BTreeSet<String> {
    let graph = transform_graph(members);
    let mut reached = BTreeSet::new();
    let mut pending = vec![root.to_owned()];
    while let Some(current) = pending.pop() {
        for dependency in graph.get(&current).into_iter().flatten() {
            if graph.contains_key(dependency) && reached.insert(dependency.clone()) {
                pending.push(dependency.clone());
            }
        }
    }
    reached
}

/// The edges by which the GCS destination reaches a crate of [`GCS_FORBIDDEN`], directly or through
/// a dependency, with the manifests' features all counted as on.
fn gcs_violations(members: &[Member]) -> Vec<String> {
    reached_through_every_dependency(members, GCS)
        .into_iter()
        .filter(|name| GCS_FORBIDDEN.contains(&name.as_str()))
        .map(|name| format!("{GCS} -> {name}"))
        .collect()
}

/// The `core/` crates (except [`COMMON_EXEMPT`]) that depend, in any section, on a crate under a
/// [`PROVIDER_AREAS`] directory.
fn common_violations(members: &[Member]) -> Vec<String> {
    let path_of = |name: &str| {
        members
            .iter()
            .find(|member| member.name == name)
            .map(|member| member.path.as_str())
    };
    let mut violations = Vec::new();
    for member in members.iter().filter(|member| {
        member.path.starts_with("core/") && !COMMON_EXEMPT.contains(&member.name.as_str())
    }) {
        for dependency in member.dependencies.union(&member.dev_dependencies) {
            if path_of(dependency)
                .is_some_and(|path| PROVIDER_AREAS.iter().any(|area| path.starts_with(area)))
            {
                violations.push(format!("{} -> {dependency}", member.name));
            }
        }
    }
    violations
}

fn non_test_lines(source: &str) -> usize {
    non_test_source(source).len()
}

/// The production lines of `source`, as counted by [`non_test_lines`].
fn non_test_source(source: &str) -> Vec<&str> {
    let lines: Vec<&str> = source.lines().collect();
    let mut kept = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        let trimmed = lines[index].trim();
        let (attribute_line, item_start) = if let Some(rest) = test_cfg_rest(trimmed) {
            let rest = rest.trim_start();
            if rest.is_empty() {
                let mut next = index + 1;
                while next < lines.len() && lines[next].trim().is_empty() {
                    next += 1;
                }
                if next < lines.len() && lines[next].trim().starts_with("#[path = \"") {
                    next += 1;
                    while next < lines.len() && lines[next].trim().is_empty() {
                        next += 1;
                    }
                }
                (true, next)
            } else {
                (true, index)
            }
        } else {
            (false, index)
        };
        let item = if attribute_line && item_start < lines.len() {
            let raw = lines[item_start].trim_start();
            let raw = test_cfg_rest(raw).unwrap_or(raw).trim_start();
            let raw = raw.strip_prefix("pub ").unwrap_or(raw);
            raw.strip_prefix("mod ").and_then(|rest| {
                let identifier = rest
                    .find(|character: char| !character.is_ascii_alphanumeric() && character != '_')
                    .unwrap_or(rest.len());
                (identifier > 0).then(|| rest[identifier..].trim_start().to_owned())
            })
        } else {
            None
        };
        match item {
            Some(rest) if rest.starts_with(';') => {
                index = item_start + 1;
            }
            Some(rest) if rest.starts_with('{') => {
                let mut depth: i64 = 0;
                let mut line = item_start;
                loop {
                    for character in lines[line].chars() {
                        match character {
                            '{' => depth += 1,
                            '}' => depth -= 1,
                            _ => {}
                        }
                    }
                    line += 1;
                    if depth <= 0 || line >= lines.len() {
                        break;
                    }
                }
                index = line;
            }
            _ => {
                kept.push(lines[index]);
                index += 1;
            }
        }
    }
    kept
}

/// The rest of `line` after a test-only `cfg` attribute: `cfg(test)`, or a conjunction that needs
/// `test` (`cfg(all(test, feature = ...))`), which is only compiled for tests too.
fn test_cfg_rest(line: &str) -> Option<&str> {
    if let Some(rest) = line.strip_prefix("#[cfg(test)]") {
        return Some(rest);
    }
    let rest = line.strip_prefix("#[cfg(all(test")?;
    rest.find(']').map(|end| &rest[end + 1..])
}

/// Explicit paths under `cfg(test)` are test-only source even when their names are descriptive.
fn declared_test_paths(parent: &Path, source: &str) -> Vec<PathBuf> {
    let lines = source.lines().map(str::trim).collect::<Vec<_>>();
    lines
        .windows(3)
        .filter_map(|declaration| {
            if declaration[0] != "#[cfg(test)]"
                || !declaration[2].starts_with("mod ")
                || !declaration[2].ends_with(';')
            {
                return None;
            }
            declaration[1]
                .strip_prefix("#[path = \"")
                .and_then(|path| path.strip_suffix("\"]"))
                .map(|path| parent.join(path))
        })
        .collect()
}

fn declared_test_files(files: &[PathBuf]) -> BTreeSet<PathBuf> {
    files
        .iter()
        .flat_map(|file| {
            declared_test_paths(file.parent().unwrap(), &fs::read_to_string(file).unwrap())
        })
        .collect()
}

fn source_files(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            if path.file_name().is_some_and(|name| name != "target") {
                source_files(&path, found);
            }
        } else if path.extension().is_some_and(|ext| ext == "rs")
            && path.file_name().is_some_and(|name| name != "tests.rs")
        {
            found.push(path);
        }
    }
}

#[test]
fn every_workspace_member_is_classified() {
    let members = members();
    let names: BTreeSet<_> = members.iter().map(|member| member.name.as_str()).collect();
    for required in std::iter::once(CORE)
        .chain(std::iter::once(RUNTIME))
        .chain(ADAPTERS.iter().copied())
        .chain(COMPOSITION_ROOTS.iter().copied())
        .chain(TOOLING.iter().copied())
        .chain(DESTINATION_RUNTIMES.iter().copied())
        .chain(TEST_SUPPORT.iter().copied())
        .chain(CLYOTE_TRANSFORM_ENGINES.iter().copied())
        .chain(CLYOTE_ENRICH_ENGINES.iter().copied())
    {
        assert!(
            names.contains(required),
            "{required} missing from the workspace graph"
        );
    }
    let unclassified: Vec<_> = names
        .iter()
        .filter(|name| {
            **name != CORE
                && **name != RUNTIME
                && !ADAPTERS.contains(name)
                && !COMPOSITION_ROOTS.contains(name)
                && !TOOLING.contains(name)
                && !DESTINATION_RUNTIMES.contains(name)
                && !TEST_SUPPORT.contains(name)
                && !CLYOTE_TRANSFORM_ENGINES.contains(name)
                && !CLYOTE_ENRICH_ENGINES.contains(name)
        })
        .collect();
    assert!(
        unclassified.is_empty(),
        "classify these workspace members as core, shared runtime, adapter, composition root, tool, test support, clyote-transform engine, or clyote-enrich engine: {unclassified:?}"
    );
    let groups: [(&str, &[&str]); 9] = [
        ("core", &[CORE]),
        ("shared runtime", &[RUNTIME]),
        ("adapter", ADAPTERS),
        ("composition root", COMPOSITION_ROOTS),
        ("tool", TOOLING),
        ("destination runtimes", DESTINATION_RUNTIMES),
        ("test support", TEST_SUPPORT),
        ("clyote-transform engine", CLYOTE_TRANSFORM_ENGINES),
        ("clyote-enrich engine", CLYOTE_ENRICH_ENGINES),
    ];
    let mut category_of = BTreeMap::new();
    for (category, group) in groups {
        for name in group {
            if let Some(previous) = category_of.insert(*name, category) {
                panic!("{name} is classified as both {previous} and {category}");
            }
        }
    }
    for (from, to, reason) in ALLOWED_EDGES {
        assert!(
            !reason.trim().is_empty(),
            "edge {from} -> {to} needs a reason"
        );
    }
    for (path, _, unit) in SIZE_ALLOWLIST {
        assert!(
            !unit.trim().is_empty(),
            "{path} needs the unit that splits it"
        );
    }
}

#[test]
fn the_gcs_destination_never_reaches_bigquery_pubsub_or_sheets() {
    let violations = gcs_violations(&members());
    assert!(
        violations.is_empty(),
        "a GCS-only build must not contain BigQuery, Pub/Sub or Sheets code: {violations:?}"
    );
}

#[test]
fn common_crates_never_depend_on_destinations_or_sources() {
    let violations = common_violations(&members());
    assert!(
        violations.is_empty(),
        "shared crates name no provider; only the shared runtime wires adapters: {violations:?}"
    );
}

#[test]
fn the_gcs_and_common_rules_bite_on_a_direct_a_transitive_and_a_dev_dependency() {
    let manifest = |name: &str, body: &str| format!("[package]\nname = \"{name}\"\n\n{body}");
    let member =
        |name: &str, path: &str, body: &str| fixture_member_at(name, path, &manifest(name, body));
    let pubsub = member(
        "clyote-pubsub",
        "providers/gcp/pubsub",
        "[dependencies]\nserde = \"1\"\n",
    );
    let client = member(
        "clyote-gcs-client",
        "providers/gcp/gcs-client",
        "[dependencies]\nclyote-pubsub = { path = \"../pubsub\" }\n",
    );
    let clean = member(
        GCS,
        "providers/gcp/gcs",
        "[dependencies]\nclyote-gcs-client = { path = \"../gcs-client\" }\nserde = \"1\"\n",
    );
    assert!(gcs_violations(&[clean.clone(), pubsub.clone()]).is_empty());
    assert_eq!(
        gcs_violations(&[clean, client, pubsub.clone()]),
        vec!["clyote-gcs -> clyote-pubsub"],
        "a dependency of a dependency is reached"
    );
    let direct = member(
        GCS,
        "providers/gcp/gcs",
        "[dependencies]\nclyote-bigquery = { path = \"../bigquery\", optional = true }\n",
    );
    let bigquery = member("clyote-bigquery", "providers/gcp/bigquery", "");
    assert_eq!(
        gcs_violations(&[direct, bigquery.clone()]),
        vec!["clyote-gcs -> clyote-bigquery"],
        "an optional dependency counts"
    );
    let dev = member(
        GCS,
        "providers/gcp/gcs",
        "[dev-dependencies]\nclyote-sheets = { path = \"../../../adapters/sheets\" }\n",
    );
    let sheets = member("clyote-sheets", "adapters/sheets", "");
    assert_eq!(
        gcs_violations(&[dev, sheets.clone()]),
        vec!["clyote-gcs -> clyote-sheets"],
        "a dev-dependency counts"
    );

    let shared = member(
        "clyote-shared",
        "core/shared",
        "[dependencies]\nclyote-gcs = { path = \"../../providers/gcp/gcs\" }\n\n[dev-dependencies]\nclyote-sheets = { path = \"../../adapters/sheets\" }\n",
    );
    let gcs = member(GCS, "providers/gcp/gcs", "");
    assert_eq!(
        common_violations(&[shared, gcs.clone(), sheets.clone()]),
        vec![
            "clyote-shared -> clyote-gcs",
            "clyote-shared -> clyote-sheets"
        ]
    );
    let sibling = member(
        "clyote-pubsub",
        "providers/gcp/pubsub",
        "[dependencies]\nclyote-gcp-auth = { path = \"../gcp-auth\" }\n",
    );
    let auth = member("clyote-gcp-auth", "providers/gcp/gcp-auth", "");
    assert!(common_violations(&[sibling, auth]).is_empty());
    let runtime = member(
        RUNTIME,
        "core/runtime",
        "[dependencies]\nclyote-gcs = { path = \"../../providers/gcp/gcs\" }\n",
    );
    assert!(
        common_violations(&[runtime, gcs, bigquery]).is_empty(),
        "the shared runtime wires adapters"
    );
}

#[test]
fn core_never_depends_on_an_adapter_or_io_sdk() {
    let graph = graph(&members());
    let mut reached = BTreeSet::new();
    let mut pending = vec![CORE.to_owned()];
    while let Some(current) = pending.pop() {
        for dependency in graph.get(&current).into_iter().flatten() {
            if graph.contains_key(dependency) && reached.insert(dependency.clone()) {
                pending.push(dependency.clone());
            }
        }
    }
    let forbidden: Vec<_> = reached
        .iter()
        .filter(|name| {
            (ADAPTERS.contains(&name.as_str())
                || name.as_str() == RUNTIME
                || COMPOSITION_ROOTS.contains(&name.as_str())
                || TOOLING.contains(&name.as_str()))
                && !allowed_edge(CORE, name)
        })
        .collect();
    assert!(
        forbidden.is_empty(),
        "clyote-core reaches adapter, composition-root or tool crates: {forbidden:?}"
    );
    let sdks: Vec<_> = std::iter::once(CORE.to_owned())
        .chain(reached.iter().cloned())
        .flat_map(|name| {
            graph[&name]
                .iter()
                .filter(|dependency| is_io_sdk(dependency))
                .map(move |dependency| format!("{name} -> {dependency}"))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        sdks.is_empty(),
        "clyote-core reaches IO/cloud SDKs: {sdks:?}"
    );
}

#[test]
fn adapters_depend_on_the_core_not_on_each_other() {
    let graph = graph(&members());
    let mut violations = Vec::new();
    for (name, dependencies) in &graph {
        for dependency in dependencies.iter().filter(|dep| graph.contains_key(*dep)) {
            let adapter_to_adapter =
                ADAPTERS.contains(&name.as_str()) && ADAPTERS.contains(&dependency.as_str());
            let core_to_member = name == CORE;
            let to_root_or_tool = COMPOSITION_ROOTS.contains(&dependency.as_str())
                || TOOLING.contains(&dependency.as_str())
                || ((name == CORE || ADAPTERS.contains(&name.as_str()))
                    && dependency.as_str() == RUNTIME);
            if (adapter_to_adapter || core_to_member || to_root_or_tool)
                && !allowed_edge(name, dependency)
            {
                violations.push(format!("{name} -> {dependency}"));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "unrecorded crate edges: {violations:?}"
    );
    for (from, to, reason) in ALLOWED_EDGES {
        assert!(
            graph.get(*from).is_some_and(|deps| deps.contains(*to)),
            "stale allowlisted edge {from} -> {to} ({reason}); remove it"
        );
    }
}

/// The adapter rule reads normal dependencies only, because a dev-dependency does not link into
/// the product. This pins the dev adapter-to-adapter edges separately, so a new one cannot appear
/// without a recorded reason.
#[test]
fn adapter_dev_dependencies_are_recorded_too() {
    let members = members();
    let mut edges = BTreeSet::new();
    for member in &members {
        if !ADAPTERS.contains(&member.name.as_str()) {
            continue;
        }
        for dependency in &member.dev_dependencies {
            if ADAPTERS.contains(&dependency.as_str()) {
                edges.insert((member.name.clone(), dependency.clone()));
            }
        }
    }
    let violations: Vec<String> = edges
        .iter()
        .filter(|(from, to)| {
            !ALLOWED_DEV_EDGES
                .iter()
                .any(|(allowed_from, allowed_to, _)| allowed_from == from && allowed_to == to)
        })
        .map(|(from, to)| format!("{from} -> {to}"))
        .collect();
    assert!(
        violations.is_empty(),
        "unrecorded adapter dev-dependencies: {violations:?}"
    );
    for (from, to, reason) in ALLOWED_DEV_EDGES {
        assert!(
            edges.contains(&((*from).to_owned(), (*to).to_owned())),
            "stale allowlisted dev edge {from} -> {to} ({reason}); remove it"
        );
    }
}

#[test]
fn core_and_adapters_never_depend_on_a_transform_and_transforms_depend_on_no_member() {
    let violations = transform_edge_violations(&transform_graph(&members()));
    assert!(
        violations.is_empty(),
        "transform crates are reached only from composition roots and depend on no workspace crate: {violations:?}"
    );
}

/// `clyote` and `clyote-ops` extract and load: they never depend on `clyote-transform`, `clyote-transform-cli` or a
/// DataFusion crate, under any feature set. The manifests list every optional dependency, so a
/// dependency behind a feature is counted too.
#[test]
fn the_extract_and_load_roots_never_reach_the_transform() {
    let violations = extract_load_violations(&members());
    assert!(
        violations.is_empty(),
        "clyote and clyote-ops never depend on clyote-transform, clyote-transform-cli or datafusion: {violations:?}"
    );
}

/// `clyote-transform-cli` never depends on the `clyote` package, and `clyote-runtime`
/// additionally never depends on `clyote-transform`, `clyote-transform-cli`, or `datafusion*`; either crate may pull
/// `clyote-http` only behind opt-in publication features (`events` for Pub/Sub, `iceberg` for
/// Iceberg REST/BigLake).
#[test]
fn clyote_transform_cli_and_runtime_stay_off_forbidden_crates_and_gate_http_behind_publication_features()
 {
    let members = members();
    let transform_violations = clyote_transform_cli_violations(&members);
    assert!(
        transform_violations.is_empty(),
        "clyote-transform-cli must never depend on clyote, and must gate clyote-http behind events/iceberg: {transform_violations:?}"
    );
    let shared_violations = runtime_violations(&members);
    assert!(
        shared_violations.is_empty(),
        "clyote-runtime must never depend on clyote, clyote-transform, clyote-transform-cli, or datafusion*, and must gate clyote-http behind events/iceberg: {shared_violations:?}"
    );
}

/// `clyote-transform` (the library) is a transform crate with no `clyote-*` dependency of any kind, and
/// `clyote-transform-cli` is the one composition root that depends on it.
#[test]
fn transform_is_a_library_with_no_clyote_dependency_and_clyote_transform_cli_is_its_root() {
    let members = members();
    let member = |name: &str| {
        members
            .iter()
            .find(|member| member.name == name)
            .unwrap_or_else(|| panic!("{name} is a workspace member"))
    };
    let transform = member("clyote-transform");
    assert!(
        CLYOTE_TRANSFORM_ENGINES.contains(&transform.name.as_str()),
        "clyote-transform is classified as a transform crate"
    );
    let clyote_dependencies: Vec<&String> = transform
        .dependencies
        .iter()
        .chain(&transform.dev_dependencies)
        .filter(|dependency| {
            dependency.starts_with("clyote") || dependency.starts_with("clyote-transform")
        })
        .collect();
    assert!(
        clyote_dependencies.is_empty(),
        "clyote-transform has no clyote-* dependency: {clyote_dependencies:?}"
    );
    let workspace_names: BTreeSet<&str> =
        members.iter().map(|member| member.name.as_str()).collect();
    let workspace_dependencies: Vec<&String> = transform
        .dependencies
        .iter()
        .chain(&transform.dev_dependencies)
        .filter(|dependency| workspace_names.contains(dependency.as_str()))
        .collect();
    assert!(
        workspace_dependencies.is_empty(),
        "clyote-transform depends on no workspace crate: {workspace_dependencies:?}"
    );
    let root = member(CLYOTE_TRANSFORM_CLI);
    assert!(
        COMPOSITION_ROOTS.contains(&CLYOTE_TRANSFORM_CLI),
        "clyote-transform-cli is a composition root"
    );
    assert!(
        root.dependencies.contains("clyote-transform"),
        "clyote-transform-cli depends on clyote-transform"
    );
    let dependents: Vec<&str> = members
        .iter()
        .filter(|member| member.dependencies.contains("clyote-transform"))
        .map(|member| member.name.as_str())
        .collect();
    assert_eq!(
        dependents,
        [CLYOTE_TRANSFORM_CLI],
        "only clyote-transform-cli depends on clyote-transform"
    );
}

/// `clyote-enrich-engine` (the library `clyote-enrich`) is an enrichment engine with no workspace dependency of any
/// kind, and `clyote-enrich-cli` is the one composition root that depends on it. Nothing else depends on an
/// Clyote Enrich crate.
#[test]
fn clyote_enrich_engine_is_a_library_with_no_workspace_dependency_and_clyote_enrich_cli_is_its_root()
 {
    let members = members();
    let member = |name: &str| {
        members
            .iter()
            .find(|member| member.name == name)
            .unwrap_or_else(|| panic!("{name} is a workspace member"))
    };
    let workspace_names: BTreeSet<&str> =
        members.iter().map(|member| member.name.as_str()).collect();
    let engine = member("clyote-enrich-engine");
    let workspace_dependencies: Vec<&String> = engine
        .dependencies
        .iter()
        .chain(&engine.dev_dependencies)
        .filter(|dependency| workspace_names.contains(dependency.as_str()))
        .collect();
    assert!(
        workspace_dependencies.is_empty(),
        "clyote-enrich-engine depends on no workspace crate: {workspace_dependencies:?}"
    );
    assert!(
        COMPOSITION_ROOTS.contains(&CLYOTE_ENRICH_CLI),
        "clyote-enrich-cli is a composition root"
    );
    assert!(
        member(CLYOTE_ENRICH_CLI)
            .dependencies
            .contains("clyote-enrich-engine"),
        "clyote-enrich-cli depends on clyote-enrich-engine"
    );
    let dependents: Vec<&str> = members
        .iter()
        .filter(|member| {
            member.dependencies.contains("clyote-enrich-engine")
                || member.dev_dependencies.contains("clyote-enrich-engine")
        })
        .map(|member| member.name.as_str())
        .collect();
    assert_eq!(
        dependents,
        [CLYOTE_ENRICH_CLI],
        "only clyote-enrich-cli depends on clyote-enrich-engine"
    );
    let on_cli: Vec<&str> = members
        .iter()
        .filter(|member| {
            member.dependencies.contains(CLYOTE_ENRICH_CLI)
                || member.dev_dependencies.contains(CLYOTE_ENRICH_CLI)
        })
        .map(|member| member.name.as_str())
        .collect();
    assert_eq!(
        on_cli,
        [PRODUCT_BINARY],
        "only the product binary depends on clyote-enrich-cli"
    );
}

/// `clyote-enrich-cli` never reaches the extract-and-load tools, the transform tool or a
/// SQL engine, under any feature set, and its workspace dependencies are the recorded list. The edge
/// to `clyote-core` is the exception that a later change removes.
#[test]
fn clyote_enrich_cli_stays_off_the_other_products_and_depends_only_on_the_recorded_crates() {
    let members = members();
    let violations = clyote_enrich_cli_violations(&members);
    assert!(
        violations.is_empty(),
        "clyote-enrich-cli never depends on clyote, clyote-ops, clyote-transform, clyote-transform-cli or datafusion: {violations:?}"
    );
    let workspace_names: BTreeSet<&str> =
        members.iter().map(|member| member.name.as_str()).collect();
    let cli = members
        .iter()
        .find(|member| member.name == CLYOTE_ENRICH_CLI)
        .expect("clyote-enrich-cli is a workspace member");
    let unexpected: Vec<&String> = cli
        .dependencies
        .iter()
        .chain(&cli.dev_dependencies)
        .filter(|dependency| workspace_names.contains(dependency.as_str()))
        .filter(|dependency| !CLYOTE_ENRICH_CLI_ALLOWED.contains(&dependency.as_str()))
        .collect();
    assert!(
        unexpected.is_empty(),
        "record a workspace dependency of clyote-enrich-cli in CLYOTE_ENRICH_CLI_ALLOWED with its reason: {unexpected:?}"
    );
    assert!(
        cli.dependencies.contains(CORE),
        "the edge to clyote-core is the recorded exception until the core split; remove the exception when it goes"
    );
}

/// The MCP server links the core and the shared runtime and enables only telemetry.
/// No workspace crate links the server but the `clyote` binary, which runs it as `clyote mcp`.
#[test]
fn the_mcp_server_depends_only_on_the_core_and_the_runtime_and_nothing_depends_on_it() {
    let members = members();
    let workspace_names: BTreeSet<&str> =
        members.iter().map(|member| member.name.as_str()).collect();
    let server = members
        .iter()
        .find(|member| member.name == MCP_SERVER)
        .expect("clyote-mcp is a workspace member");
    let unexpected: Vec<&String> = server
        .dependencies
        .iter()
        .chain(&server.dev_dependencies)
        .filter(|dependency| workspace_names.contains(dependency.as_str()))
        .filter(|dependency| !MCP_SERVER_ALLOWED.contains(&dependency.as_str()))
        .collect();
    assert!(
        unexpected.is_empty(),
        "clyote-mcp runs the clyote executable and links no other workspace crate: {unexpected:?}"
    );
    let features = feature_table(&server.manifest);
    assert_eq!(features.len(), 3);
    assert_eq!(features["default"], ["otel-otlp"]);
    assert_eq!(features["otel"], ["clyote-runtime/otel"]);
    assert_eq!(features["otel-otlp"], ["otel", "clyote-runtime/otel-otlp"]);
    assert!(
        server
            .manifest
            .lines()
            .any(|line| line.starts_with("clyote-runtime =")
                && line.contains("default-features = false")),
        "clyote-mcp chooses its runtime features explicitly"
    );
    let dependents: Vec<&str> = members
        .iter()
        .filter(|member| member.name != PRODUCT_BINARY)
        .filter(|member| {
            member.dependencies.contains(MCP_SERVER) || member.dev_dependencies.contains(MCP_SERVER)
        })
        .map(|member| member.name.as_str())
        .collect();
    assert!(
        dependents.is_empty(),
        "only the clyote binary depends on clyote-mcp: {dependents:?}"
    );
}

/// A slim build leaves a surface out, so each is an optional dependency that its own feature names
/// and nothing else turns on, and `full` is all of them.
#[test]
fn the_clyote_binary_holds_each_surface_behind_its_own_feature() {
    let members = members();
    let binary = members
        .iter()
        .find(|member| member.name == PRODUCT_BINARY)
        .expect("clyote is a workspace member");
    let table = feature_table(&binary.manifest);
    let specs = dependency_specs(&binary.manifest, false);
    for &(feature, package) in OPTIONAL_SURFACES {
        assert!(
            specs.get(package).is_some_and(|spec| spec.optional),
            "{package} must be an optional dependency of the clyote binary"
        );
        assert_eq!(table[feature], [format!("dep:{package}")], "{feature}");
    }
    assert!(
        specs
            .get("clyote-extract")
            .is_some_and(|spec| !spec.optional),
        "extract and load is always linked"
    );
    let mut full = table["full"].clone();
    full.sort();
    assert_eq!(full, ["enrich", "mcp", "ops", "transform"]);
    let slim = ["gcs", "http", "localfs", "otel-otlp", "secrets"]
        .map(str::to_owned)
        .to_vec();
    let closure = feature_closure(&table, &slim);
    for &(feature, _) in OPTIONAL_SURFACES {
        assert!(
            !closure.contains(feature),
            "the adapter features turn on `{feature}`"
        );
    }
}

fn fixture_member(name: &str, manifest: &str) -> Member {
    fixture_member_at(name, "", manifest)
}

fn fixture_member_at(name: &str, path: &str, manifest: &str) -> Member {
    Member {
        name: name.to_owned(),
        path: path.to_owned(),
        dir: PathBuf::new(),
        dependencies: crate_dependencies(manifest).1,
        dev_dependencies: crate_dev_dependencies(manifest),
        manifest: manifest.to_owned(),
    }
}

#[test]
fn extract_and_load_rule_bites_on_a_direct_a_transitive_and_a_gated_dependency() {
    let manifest = |name: &str, body: &str| format!("[package]\nname = \"{name}\"\n\n{body}");
    let leaf = fixture_member(
        "clyote-cloud",
        &manifest(
            "clyote-cloud",
            "[dependencies]\nclyote-transform = { path = \"../clyote-transform\" }\n",
        ),
    );
    let clean = fixture_member(
        "clyote-extract",
        &manifest("clyote-extract", "[dependencies]\nserde = \"1\"\n"),
    );
    assert!(extract_load_violations(&[clean]).is_empty());
    let direct = fixture_member(
        "clyote-extract",
        &manifest(
            "clyote-extract",
            "[dependencies]\nclyote-transform = { path = \"../clyote-transform\", optional = true }\n\n[features]\ntransform = [\"dep:clyote-transform\"]\n",
        ),
    );
    assert_eq!(
        extract_load_violations(&[direct]),
        vec!["clyote-extract -> clyote-transform"]
    );
    let transitive = fixture_member(
        "clyote-ops",
        &manifest(
            "clyote-ops",
            "[dependencies]\nclyote-cloud = { path = \"../clyote-cloud\" }\n",
        ),
    );
    assert_eq!(
        extract_load_violations(&[transitive, leaf]),
        vec!["clyote-ops -> clyote-transform"],
        "a dependency of a dependency is reached"
    );
    let engine = fixture_member(
        "clyote-extract",
        &manifest(
            "clyote-extract",
            "[dev-dependencies]\ndatafusion = \"52\"\nclyote-transform-cli = { path = \"../clyote-transform-cli\" }\n",
        ),
    );
    assert_eq!(
        extract_load_violations(&[engine]),
        vec![
            "clyote-extract -> clyote-transform-cli",
            "clyote-extract -> datafusion"
        ],
        "a dev-dependency counts, and so do the engine and the tool"
    );
}

#[test]
fn enrich_rules_bite_on_a_forbidden_a_transitive_and_an_engine_edge() {
    let manifest = |name: &str, body: &str| format!("[package]\nname = \"{name}\"\n\n{body}");
    let clean = fixture_member(
        "clyote-enrich-cli",
        &manifest(
            "clyote-enrich-cli",
            "[dependencies]\nclyote-enrich-engine = { path = \"../engine\" }\nclyote-core = { path = \"../../core/core\" }\n",
        ),
    );
    assert!(clyote_enrich_cli_violations(&[clean]).is_empty());
    let direct = fixture_member(
        "clyote-enrich-cli",
        &manifest(
            "clyote-enrich-cli",
            "[dependencies]\nclyote = { path = \"../clyote\" }\nclyote-transform = { path = \"../clyote-transform\" }\ndatafusion = \"52\"\n",
        ),
    );
    assert_eq!(
        clyote_enrich_cli_violations(&[direct]),
        vec![
            "clyote-enrich-cli -> clyote",
            "clyote-enrich-cli -> clyote-transform",
            "clyote-enrich-cli -> datafusion"
        ]
    );
    let leaf = fixture_member(
        "clyote-cloud",
        &manifest(
            "clyote-cloud",
            "[dependencies]\nclyote-transform-cli = { path = \"../clyote-transform-cli\" }\n",
        ),
    );
    let transitive = fixture_member(
        "clyote-enrich-cli",
        &manifest(
            "clyote-enrich-cli",
            "[dependencies]\nclyote-cloud = { path = \"../clyote-cloud\" }\n",
        ),
    );
    assert_eq!(
        clyote_enrich_cli_violations(&[transitive, leaf]),
        vec!["clyote-enrich-cli -> clyote-transform-cli"],
        "a dependency of a dependency is reached"
    );
    // The extract-and-load roots never reach a Clyote Enrich crate.
    let reaches_enrich = fixture_member(
        "clyote-extract",
        &manifest(
            "clyote-extract",
            "[dependencies]\nclyote-enrich-engine = { path = \"../clyote-enrich\" }\n",
        ),
    );
    assert_eq!(
        extract_load_violations(&[reaches_enrich]),
        vec!["clyote-extract -> clyote-enrich-engine"]
    );
    // An engine may not depend on a workspace crate, and core may not depend on an engine.
    let graph: BTreeMap<String, BTreeSet<String>> = [
        (CORE.to_owned(), ["clyote-enrich-engine".to_owned()].into()),
        ("clyote-enrich-engine".to_owned(), [CORE.to_owned()].into()),
    ]
    .into();
    assert_eq!(
        transform_edge_violations(&graph),
        vec![
            "clyote-core -> clyote-enrich-engine",
            "clyote-enrich-engine -> clyote-core"
        ]
    );
}

#[test]
fn clyote_transform_cli_rule_follows_features_and_default_features() {
    let manifest = |name: &str, body: &str| format!("[package]\nname = \"{name}\"\n\n{body}");
    let gcp = fixture_member(
        "clyote-cloud",
        &manifest(
            "clyote-cloud",
            "[features]\ndefault = [\"bigquery\"]\nbigquery = [\"dep:clyote-http\"]\npubsub = [\"dep:clyote-http\"]\nbiglake = [\"dep:clyote-iceberg\", \"clyote-iceberg/rest\"]\n\n[dependencies]\nclyote-http = { path = \"../clyote-http\", optional = true }\nclyote-iceberg = { path = \"../clyote-iceberg\", optional = true }\n",
        ),
    );
    let iceberg = fixture_member(
        "clyote-iceberg",
        &manifest(
            "clyote-iceberg",
            "[features]\ndefault = []\nrest = [\"dep:clyote-http\"]\n\n[dependencies]\nclyote-http = { path = \"../clyote-http\", optional = true }\n",
        ),
    );
    let http = fixture_member(
        "clyote-http",
        &manifest("clyote-http", "[dependencies]\nurl = \"2\"\n"),
    );
    let cli = |dependency: &str| {
        fixture_member(
            "clyote-transform-cli",
            &manifest(
                "clyote-transform-cli",
                &format!("[dependencies]\nclyote-cloud = {dependency}\n"),
            ),
        )
    };
    let check = |dependency: &str| {
        clyote_transform_cli_violations(&[
            cli(dependency),
            gcp.clone(),
            iceberg.clone(),
            http.clone(),
        ])
    };
    assert!(
        check("{ path = \"../clyote-cloud\", default-features = false }").is_empty(),
        "default features off and none named: no HTTP stack"
    );
    for (case, dependency) in [
        ("the default features", "{ path = \"../clyote-cloud\" }"),
        (
            "a feature that enables it",
            "{ path = \"../clyote-cloud\", default-features = false, features = [\"pubsub\"] }",
        ),
        (
            "a feature that enables a feature of a dependency",
            "{ path = \"../clyote-cloud\", default-features = false, features = [\"biglake\"] }",
        ),
    ] {
        assert_eq!(
            check(dependency),
            vec!["clyote-transform-cli -> clyote-http"],
            "{case} must be reported"
        );
    }
    let direct = fixture_member(
        "clyote-transform-cli",
        &manifest(
            "clyote-transform-cli",
            "[dev-dependencies]\nclyote = { path = \"../clyote-cli\" }\n",
        ),
    );
    assert_eq!(
        clyote_transform_cli_violations(&[direct]),
        vec!["clyote-transform-cli -> clyote"]
    );
    let gated_ok = fixture_member(
        "clyote-transform-cli",
        &manifest(
            "clyote-transform-cli",
            "[features]\ndefault = []\nevents = [\"clyote-cloud/pubsub\"]\niceberg = [\"clyote-cloud/biglake\"]\n\n[dependencies]\nclyote-cloud = { path = \"../clyote-cloud\", default-features = false }\n",
        ),
    );
    assert!(
        clyote_transform_cli_violations(&[gated_ok, gcp.clone(), iceberg.clone(), http.clone()])
            .is_empty(),
        "clyote-http is allowed behind events or iceberg"
    );
    let leaked_feature = fixture_member(
        "clyote-transform-cli",
        &manifest(
            "clyote-transform-cli",
            "[features]\ndefault = []\nextra = [\"clyote-cloud/pubsub\"]\n\n[dependencies]\nclyote-cloud = { path = \"../clyote-cloud\", default-features = false }\n",
        ),
    );
    assert_eq!(
        clyote_transform_cli_violations(&[
            leaked_feature,
            gcp.clone(),
            iceberg.clone(),
            http.clone()
        ]),
        vec!["clyote-transform-cli -> clyote-http"],
        "clyote-http must not be pulled outside events/iceberg"
    );
    let enrich_behind_events = fixture_member(
        "clyote-transform-cli",
        &manifest(
            "clyote-transform-cli",
            "[features]\ndefault = []\nevents = [\"dep:clyote-enrich-engine\"]\n\n[dependencies]\nclyote-enrich-engine = { path = \"../clyote-enrich-engine\", optional = true }\n",
        ),
    );
    assert_eq!(
        clyote_transform_cli_violations(&[enrich_behind_events]),
        vec!["clyote-transform-cli -> clyote-enrich-engine"],
        "forbidden crates cannot hide behind events"
    );
    let bad_runtime = fixture_member(
        "clyote-runtime",
        &manifest(
            "clyote-runtime",
            "[features]\ndefault = []\nevents = [\"clyote-cloud/pubsub\"]\n\n[dependencies]\nclyote-cloud = { path = \"../clyote-cloud\" }\nclyote-transform = { path = \"../clyote-transform\", optional = true }\ndatafusion = \"52\"\nclyote-ops = { path = \"../clyote-ops\" }\n",
        ),
    );
    assert_eq!(
        runtime_violations(&[bad_runtime, gcp, iceberg, http]),
        vec![
            "clyote-runtime -> clyote-http",
            "clyote-runtime -> clyote-ops",
            "clyote-runtime -> clyote-transform",
            "clyote-runtime -> datafusion",
        ]
    );
}

#[test]
fn transform_edge_rule_reports_each_forbidden_edge_and_allows_the_composition_root() {
    let set = |names: &[&str]| {
        names
            .iter()
            .map(|name| name.to_string())
            .collect::<BTreeSet<String>>()
    };
    let graph = BTreeMap::from([
        (CORE.to_owned(), set(&["clyote-transform"])),
        ("clyote-http".to_owned(), set(&["clyote-transform"])),
        ("clyote".to_owned(), set(&["clyote-transform"])),
        (
            "clyote-transform".to_owned(),
            set(&["arrow", "clyote-core"]),
        ),
    ]);
    assert_eq!(
        transform_edge_violations(&graph),
        vec![
            "clyote-core -> clyote-transform",
            "clyote-http -> clyote-transform",
            "clyote-transform -> clyote-core",
        ],
        "core and adapters may not depend on a transform, a transform may not depend on a workspace crate, and a composition root may"
    );
}

#[test]
fn transform_edge_rule_counts_dev_dependencies() {
    // A dev-dependency builds with the crate's tests, so core or a transform may not reach the other through one.
    let core = "[package]\nname = \"clyote-core\"\n\n[dev-dependencies]\nclyote-transform = { path = \"../clyote-transform\" }\n";
    let transform = "[package]\nname = \"clyote-transform\"\n\n[dev-dependencies.clyote-core]\npath = \"../clyote-core\"\n";
    let (core_name, core_dependencies) = crate_dependencies(core);
    let (transform_name, transform_dependencies) = crate_dependencies(transform);
    let fixture = |name: String, dependencies: BTreeSet<String>| Member {
        name,
        path: String::new(),
        dir: PathBuf::new(),
        dependencies,
        dev_dependencies: BTreeSet::new(),
        manifest: String::new(),
    };
    let members = [
        Member {
            dev_dependencies: crate_dev_dependencies(core),
            ..fixture(core_name, core_dependencies)
        },
        Member {
            dev_dependencies: crate_dev_dependencies(transform),
            ..fixture(transform_name, transform_dependencies)
        },
    ];
    assert_eq!(
        transform_edge_violations(&transform_graph(&members)),
        vec![
            "clyote-core -> clyote-transform",
            "clyote-transform -> clyote-core"
        ],
        "a dev-dependency is a dependency for the transform rules"
    );
}

#[test]
fn source_files_stay_within_one_concern() {
    let root = workspace_root();
    let mut files = Vec::new();
    for member in members() {
        for dir in ["src", "benches", "examples"] {
            let path = member.dir.join(dir);
            if path.is_dir() {
                source_files(&path, &mut files);
            }
        }
    }
    let declared_tests = declared_test_files(&files);
    let allowlist: BTreeMap<_, _> = SIZE_ALLOWLIST
        .iter()
        .map(|(path, lines, unit)| (*path, (*lines, *unit)))
        .collect();
    let mut violations = Vec::new();
    let mut seen = BTreeSet::new();
    for file in files {
        if declared_tests.contains(&file) {
            continue;
        }
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let lines = non_test_lines(&fs::read_to_string(&file).unwrap());
        match allowlist.get(relative.as_str()) {
            Some((recorded, unit)) => {
                seen.insert(relative.clone());
                if lines <= MAX_NON_TEST_LINES {
                    violations.push(format!(
                        "{relative}: now {lines} non-test lines; remove its allowlist entry"
                    ));
                } else if lines != *recorded {
                    violations.push(format!(
                        "{relative}: {lines} non-test lines but {recorded} recorded ({unit} splits it); \
                         shrink the entry if it shrank, split the file if it grew"
                    ));
                }
            }
            None if lines > MAX_NON_TEST_LINES => violations.push(format!(
                "{relative}: {lines} non-test lines exceeds {MAX_NON_TEST_LINES}; split it by concern"
            )),
            None => {}
        }
    }
    for path in allowlist.keys() {
        if !seen.contains(*path) {
            violations.push(format!("{path}: allowlisted but missing; remove its entry"));
        }
    }
    assert!(
        violations.is_empty(),
        "file size guard:\n{}",
        violations.join("\n")
    );
}

#[test]
fn line_counting_and_manifest_parsing_handle_supported_forms() {
    assert_eq!(non_test_lines("fn a() {}\nfn b() {}\n"), 2);
    assert_eq!(
        non_test_lines(
            "fn a() {}\n#[cfg(test)]\nmod tests {\n    #[test]\n    fn t() {}\n}\nfn after() {}\n"
        ),
        2,
        "an inline test module is skipped through its closing brace"
    );
    assert_eq!(
        non_test_lines("fn a() {}\n#[cfg(test)]\nmod tests;\nfn b() {}\nfn c() {}\n"),
        3,
        "an out-of-line `mod tests;` removes only its declaration"
    );
    assert_eq!(
        non_test_lines("fn a() {}\n#[cfg(test)] mod tests {\n    fn t() {}\n}\nfn b() {}\n"),
        2,
        "a one-line cfg(test) test module is recognised"
    );
    assert_eq!(
        non_test_lines(
            "fn a() {}\n#[cfg(all(test, feature = \"gcs\"))]\nmod tests {\n    fn t() {}\n}\nfn b() {}\n"
        ),
        2,
        "a test module gated on test and a feature is recognised"
    );
    assert_eq!(
        non_test_lines("fn a() {}\n#[cfg(test)]\nfn helper() {}\nfn b() {}\n"),
        4,
        "a cfg(test) item that is not the test module is counted"
    );
    assert_eq!(
        non_test_lines(
            "fn a() {}\n#[cfg(test)]\nmod protocol_write_tests {\n    fn t() {}\n}\nfn b() {}\n"
        ),
        2,
        "named test modules do not count as production orchestration"
    );
    assert_eq!(
        non_test_lines(
            "fn a() {}\n#[cfg(test)]\n#[path = \"feature_tests.rs\"]\nmod feature_tests;\nfn b() {}\n"
        ),
        2,
        "explicitly pathed test declarations do not count as production"
    );
    assert_eq!(
        declared_test_paths(
            Path::new("src"),
            "#[cfg(test)]\n#[path = \"feature_tests.rs\"]\nmod feature_tests;\n#[path = \"production.rs\"]\nmod production;\n"
        ),
        [PathBuf::from("src/feature_tests.rs")],
        "only an explicitly cfg(test) path is test-only"
    );
    let (name, deps) = crate_dependencies(
        "[package]\nname = \"demo\" # comment\n\n[dependencies]\nfoo = \"1\"\nbar.workspace = true\ngcp = { package = \"clyote-cloud\", path = \"x\" }\n\n[dependencies.clyote-http]\npath = \"y\"\n\n[target.'cfg(unix)'.dependencies]\nunixy = \"1\"\n\n[build-dependencies]\nbuildy = \"1\"\n\n[dev-dependencies]\nbaz = \"1\"\n",
    );
    assert_eq!(name, "demo");
    assert_eq!(
        deps,
        BTreeSet::from([
            "bar".to_owned(),
            "buildy".to_owned(),
            "foo".to_owned(),
            "clyote-cloud".to_owned(),
            "clyote-http".to_owned(),
            "unixy".to_owned(),
        ])
    );
    assert_eq!(
        workspace_member_paths("[workspace]\nmembers = [\n  \"a\",\n  \"b/c\",\n]\n"),
        vec!["a".to_owned(), "b/c".to_owned()]
    );
    assert!(is_io_sdk("tokio") && is_io_sdk("google-cloud-storage") && is_io_sdk("aws-sdk-s3"));
    assert!(!is_io_sdk("arrowhead") && !is_io_sdk("serde_json"));
}

fn all_rust_files(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            all_rust_files(&path, found);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            found.push(path);
        }
    }
}

/// Verbs that `docs/architecture/names.md` replaces, each with the one to use.
const VERBS_THAT_GO: &[(&str, &str)] = &[
    (
        "get_",
        "`read_` for a disk, a store or a wire, `find_` when it may answer nothing, no verb for a getter",
    ),
    ("lookup_", "`find_`"),
    ("persist_", "`write_`"),
    ("save_", "`write_`, or `set_` for a value held in memory"),
];

/// Functions whose name is not ours: methods of a trait of another crate or of the standard
/// library's habit, and a call of a cloud API.
const NAMES_FROM_OUTSIDE: &[&str] = &[
    "get_blob",
    "get_mut",
    "get_statement_result",
    "get_store",
    "get_table",
    "get_value",
];

/// Short names that `docs/architecture/names.md` keeps out of signatures and fields.
const SHORT_NAMES: &[(&str, &str)] = &[
    ("cfg", "config"),
    ("conn", "connection"),
    ("ctx", "context"),
    ("opts", "options"),
    ("req", "request"),
    ("resp", "response"),
    ("stmt", "statement"),
    ("val", "value"),
];

/// The production lines of every member, each with its place: `(path, line)`.
fn production_lines() -> Vec<(String, String)> {
    let root = workspace_root();
    let mut files = Vec::new();
    for member in members() {
        let src = member.dir.join("src");
        if src.is_dir() {
            source_files(&src, &mut files);
        }
    }
    assert!(!files.is_empty(), "no sources found");
    let declared_tests = declared_test_files(&files);
    let mut found = Vec::new();
    for file in files {
        if declared_tests.contains(&file) {
            continue;
        }
        let path = file.strip_prefix(&root).unwrap_or(&file);
        let path = path.to_string_lossy().replace('\\', "/");
        for line in non_test_source(&fs::read_to_string(&file).unwrap()) {
            found.push((path.clone(), line.trim().to_owned()));
        }
    }
    found
}

/// The name of the function a line declares.
fn declared_function(line: &str) -> Option<&str> {
    let at = line.find("fn ")?;
    let before = &line[..at];
    let only_qualifiers = before.split_whitespace().all(|word| {
        word.starts_with("pub")
            || matches!(word, "async" | "const" | "unsafe" | "extern" | "in")
            || word.ends_with(')')
    });
    let name = &line[at + 3..];
    let end = name
        .find(|character: char| !character.is_ascii_alphanumeric() && character != '_')
        .unwrap_or(name.len());
    (only_qualifiers && end > 0).then(|| &name[..end])
}

/// Whether a line gives `name` a type: a parameter, a field or a typed `let`. A comment and the
/// text of a string do not count.
fn gives_a_type_to(line: &str, name: &str) -> bool {
    if line.starts_with("//") {
        return false;
    }
    line.match_indices(name).any(|(at, _)| {
        let before = &line[..at];
        let word_starts = !before
            .ends_with(|character: char| character.is_ascii_alphanumeric() || character == '_');
        let in_text = before.matches('"').count() % 2 == 1;
        word_starts && !in_text && line[at + name.len()..].starts_with(": ")
    })
}

/// One act has one verb (`docs/architecture/names.md`).
#[test]
fn functions_use_the_verb_of_their_act() {
    let mut problems = Vec::new();
    for (path, line) in production_lines() {
        let Some(name) = declared_function(&line) else {
            continue;
        };
        if NAMES_FROM_OUTSIDE.contains(&name) {
            continue;
        }
        for (verb, instead) in VERBS_THAT_GO {
            if name.starts_with(verb) {
                problems.push(format!("{path}: `{name}`: use {instead}"));
            }
        }
    }
    assert!(
        problems.is_empty(),
        "functions named with a verb that docs/architecture/names.md replaces:\n{}",
        problems.join("\n")
    );
}

/// A signature and a field say the whole word (`docs/architecture/names.md`).
#[test]
fn short_names_stay_out_of_signatures_and_fields() {
    let mut problems = Vec::new();
    for (path, line) in production_lines() {
        for (name, whole) in SHORT_NAMES {
            if gives_a_type_to(&line, name) {
                problems.push(format!("{path}: `{name}`: write `{whole}`: {line}"));
            }
        }
    }
    assert!(
        problems.is_empty(),
        "short names that docs/architecture/names.md keeps out of signatures and fields:\n{}",
        problems.join("\n")
    );
}

#[test]
fn the_scanners_of_names_read_declarations_only() {
    assert_eq!(declared_function("fn save_state("), Some("save_state"));
    assert_eq!(
        declared_function("pub(crate) async fn get_rows<T>("),
        Some("get_rows")
    );
    assert_eq!(
        declared_function("pub(in crate::commands) fn read(&self)"),
        Some("read")
    );
    assert_eq!(declared_function("// the fn save_state wrote it"), None);
    assert_eq!(declared_function("run: fn(&str) -> bool,"), None);
    assert!(gives_a_type_to("fn open(conn: &Connection) {", "conn"));
    assert!(gives_a_type_to("pub cfg: Config,", "cfg"));
    assert!(gives_a_type_to("let val: Value = parse()?;", "val"));
    assert!(!gives_a_type_to("interval: Duration,", "val"));
    assert!(!gives_a_type_to("let conn = open()?;", "conn"));
    assert!(!gives_a_type_to("\"pipeline_id = conn: none\",", "conn"));
    assert!(!gives_a_type_to("/// conn: the connection", "conn"));
}

#[test]
fn core_source_never_names_a_destination_provider() {
    let root = workspace_root();
    let mut files = Vec::new();
    all_rust_files(&root.join("core/core/src"), &mut files);
    assert!(!files.is_empty(), "core sources not found");
    let mut violations = Vec::new();
    let mut measured = BTreeMap::new();
    for file in files {
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        for (number, line) in fs::read_to_string(&file).unwrap().lines().enumerate() {
            // The layout reserves these logical record families for every backend.
            if relative == "core/core/src/commit/hidden_area.rs"
                && matches!(line.trim(), "\"bigquery-commits\"," | "\"duckdb-commits\",")
            {
                continue;
            }
            let scrubbed = line.to_ascii_lowercase();
            if DESTINATION_PROVIDER_NAMES
                .iter()
                .any(|name| scrubbed.contains(name))
            {
                *measured.entry(relative.clone()).or_insert(0) += 1;
                violations.push(format!("{relative}:{}: {}", number + 1, line.trim()));
            }
        }
    }
    let recorded = ratchet_records(std::iter::empty());
    let problems = ratchet_problems(&measured, &recorded);
    assert!(
        problems.is_empty(),
        "clyote-core names a destination provider; register it through the destination contract instead:\n{}\n{}",
        problems.join("\n"),
        violations.join("\n")
    );
}

#[test]
fn cli_source_never_orchestrates_runs() {
    let root = workspace_root();
    let mut files = Vec::new();
    source_files(&root.join("cli/extract/src"), &mut files);
    source_files(&root.join("core/runtime/src"), &mut files);
    assert!(!files.is_empty(), "CLI sources not found");
    let declared_tests = declared_test_files(&files);
    let mut measured: BTreeMap<String, usize> = BTreeMap::new();
    for file in files {
        if declared_tests.contains(&file) {
            continue;
        }
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let source = fs::read_to_string(&file).unwrap();
        for line in non_test_source(&source) {
            for name in CLI_FORBIDDEN_ORCHESTRATION {
                if line.contains(name) {
                    *measured.entry(format!("{relative} ({name})")).or_insert(0) += 1;
                }
            }
        }
    }
    assert_ratchet(
        "the CLI orchestrates runs itself; call the core or adapter run entry point instead, or record the exception in KNOWN_EXCEPTIONS",
        &measured,
        &ratchet_records(recorded_exceptions(CLI_ORCHESTRATION_RULE).into_iter()),
    );
}

/// Retry release is restricted to DuckDB, which owns its own staging, SQL Server, whose run key
/// and receipt decide on the next attempt whether a lost commit landed (its staging is session-local,
/// so the next attempt extracts again under the same run), and resumable
/// maintenance, whose confirmed outputs remain protected by the continuation registry and GC.
/// Unconfirmed maintenance output may be collected and is rewritten on retry.
#[test]
fn retry_release_is_limited_to_protected_staging_owners() {
    let root = workspace_root();
    let mut files = Vec::new();
    for area in [
        "cli",
        "engine",
        "core",
        "sources",
        "destinations",
        "adapters",
        "providers",
    ] {
        source_files(&root.join(area), &mut files);
    }
    let declared_tests = declared_test_files(&files);
    let callers = files
        .iter()
        .filter(|file| {
            if declared_tests.contains(*file) {
                return false;
            }
            let relative = file
                .strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            !relative.contains("/tests")
                && !relative.ends_with("tests.rs")
                && relative != "core/core/src/commit/recovery.rs"
                && relative != "core/core/src/commit.rs"
                && non_test_source(&fs::read_to_string(file).unwrap())
                    .iter()
                    .any(|line| line.contains("release_run_for_retry"))
        })
        .map(|file| {
            file.strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/")
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        callers,
        BTreeSet::from([
            "core/core/src/commit/repartition/resumable.rs".to_owned(),
            "adapters/duckdb/src/run.rs".to_owned(),
            "adapters/mssql/src/run.rs".to_owned(),
        ])
    );
}

/// Production planning, registry lookup and commit projection select registered
/// capabilities. One default stays: the destination type of a plan from the low-level compiler.
#[test]
fn object_storage_runtime_has_no_provider_selection_or_transport_encoding() {
    let root = workspace_root();
    let mut files = Vec::new();
    all_rust_files(&root.join("core/core/src"), &mut files);
    // An explicitly pathed cfg(test) module may have a descriptive filename.
    // Its parent declaration, rather than a filename guess, establishes that it is test code.
    let declared_test_files = declared_test_files(&files);
    let mut measured = BTreeMap::new();
    let mut serialized_defaults = 0;
    for file in files {
        if declared_test_files.contains(&file) {
            continue;
        }
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if relative.contains("/tests/") || relative.ends_with("/tests.rs") {
            continue;
        }
        let source = fs::read_to_string(&file).unwrap();
        for line in non_test_source(&source) {
            if relative == "core/core/src/commit/pointer.rs" && line.trim() == "\"gcs\".into()" {
                serialized_defaults += 1;
                continue;
            }
            for forbidden in [
                "\"gcs\"",
                "\"duckdb\"",
                "\"bigquery\"",
                "\"gs://",
                "BUILT_IN_DESTINATION",
                "has_no_gcs_bucket",
                "gcs_bucket::",
            ] {
                if line.contains(forbidden) {
                    *measured
                        .entry(format!("{relative} ({forbidden})"))
                        .or_insert(0) += 1;
                }
            }
        }
    }
    assert_eq!(
        serialized_defaults, 1,
        "keep the low-level compiler's destination default explicit"
    );
    assert_ratchet(
        "select storage through adapter contracts; preserve provider encodings in adapters",
        &measured,
        &ratchet_records(std::iter::once((
            "core/core/src/transform/stage.rs (\"gcs\")".to_owned(),
            1,
            "follow-up: a destination flag for stages replaces the list of types",
        ))),
    );
}

/// Module declarations of `source`: (name, `#[path]` value, under a test `cfg`).
fn module_declarations(source: &str) -> Vec<(String, Option<String>, bool)> {
    let lines: Vec<&str> = source.lines().map(str::trim).collect();
    let mut found = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        let declaration = line
            .strip_prefix("mod ")
            .or_else(|| line.strip_prefix("pub mod "))
            .or_else(|| line.strip_prefix("pub(crate) mod "));
        let Some(name) = declaration.and_then(|rest| rest.strip_suffix(';')) else {
            continue;
        };
        let (mut path, mut gated) = (None, false);
        for attribute in lines[..index]
            .iter()
            .rev()
            .take_while(|line| line.starts_with("#["))
        {
            if let Some(value) = attribute
                .strip_prefix("#[path = \"")
                .and_then(|value| value.strip_suffix("\"]"))
            {
                path = Some(value.to_owned());
            }
            gated |= test_cfg_rest(attribute).is_some();
        }
        found.push((name.trim().to_owned(), path, gated));
    }
    found
}

/// The file that `mod name;` declared in `declaring` loads: its `#[path]`, or `name.rs` /
/// `name/mod.rs` beside the declaring module.
fn module_file(declaring: &Path, name: &str, path: Option<&str>) -> Option<PathBuf> {
    let parent = declaring.parent()?;
    if let Some(path) = path {
        return Some(parent.join(path)).filter(|target| target.is_file());
    }
    let stem = declaring.file_stem()?.to_str()?;
    let base = match stem {
        "mod" | "lib" | "main" => parent.to_path_buf(),
        _ => parent.join(stem),
    };
    [
        base.join(format!("{name}.rs")),
        base.join(name).join("mod.rs"),
    ]
    .into_iter()
    .find(|candidate| candidate.is_file())
}

/// Files that compile only for tests: a module declared under a test `cfg`, and every module
/// declared inside such a file. Unlike [`declared_test_files`], which only follows `#[path]`,
/// this resolves `#[cfg(test)] mod name;` to its file, so new scans skip test modules.
fn test_only_files(files: &[PathBuf]) -> BTreeSet<PathBuf> {
    let mut test_only = BTreeSet::new();
    let mut queue: Vec<(PathBuf, bool)> = files.iter().map(|file| (file.clone(), false)).collect();
    while let Some((file, inherited)) = queue.pop() {
        let source = fs::read_to_string(&file).unwrap();
        for (name, path, gated) in module_declarations(&source) {
            if !(inherited || gated) {
                continue;
            }
            if let Some(target) = module_file(&file, &name, path.as_deref())
                && test_only.insert(target.clone())
            {
                queue.push((target, true));
            }
        }
    }
    test_only
}

fn relative_path(root: &Path, file: &Path) -> String {
    file.strip_prefix(root)
        .unwrap()
        .to_string_lossy()
        .replace('\\', "/")
}

/// Source files of every workspace member.
fn src_files_of_members(_root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for member in members() {
        let src = member.dir.join("src");
        if src.is_dir() {
            source_files(&src, &mut files);
        }
    }
    files
}

/// Hits from `scan` over the non-test lines of `files`, counted per `"{file} ({hit})"`.
/// Test-only files ([`test_only_files`]), `tests/` directories and `tests.rs` are skipped.
fn count_hits(
    root: &Path,
    files: &[PathBuf],
    scan: fn(&str) -> Vec<&'static str>,
) -> BTreeMap<String, usize> {
    let declared_tests = test_only_files(files);
    let mut counts = BTreeMap::new();
    for file in files {
        let relative = relative_path(root, file);
        if declared_tests.contains(file)
            || relative.contains("/tests/")
            || relative.ends_with("/tests.rs")
        {
            continue;
        }
        for line in non_test_source(&fs::read_to_string(file).unwrap()) {
            for hit in scan(line) {
                *counts.entry(format!("{relative} ({hit})")).or_insert(0) += 1;
            }
        }
    }
    counts
}

fn ratchet_records<'a>(
    entries: impl Iterator<Item = (String, usize, &'a str)>,
) -> BTreeMap<String, (usize, &'a str)> {
    entries
        .map(|(key, count, unit)| (key, (count, unit)))
        .collect()
}

/// Disagreements between measured counts and a ratchet: an unrecorded count, a count that
/// changed (raise or lower the entry), and a recorded entry that no longer matches.
fn ratchet_problems(
    measured: &BTreeMap<String, usize>,
    recorded: &BTreeMap<String, (usize, &str)>,
) -> Vec<String> {
    let mut problems = Vec::new();
    for (key, count) in measured {
        match recorded.get(key) {
            None => problems.push(format!(
                "{key}: {count} found and not recorded; fix it or record it with its unit"
            )),
            Some((expected, _)) if expected != count => problems.push(format!(
                "{key}: {count} found but {expected} recorded; update the entry"
            )),
            Some(_) => {}
        }
    }
    for (key, (expected, unit)) in recorded {
        if !measured.contains_key(key) {
            problems.push(format!(
                "{key}: {expected} recorded ({unit}) but none found; remove the entry"
            ));
        }
    }
    problems
}

fn assert_ratchet(
    what: &str,
    measured: &BTreeMap<String, usize>,
    recorded: &BTreeMap<String, (usize, &str)>,
) {
    let problems = ratchet_problems(measured, recorded);
    assert!(problems.is_empty(), "{what}:\n{}", problems.join("\n"));
}

/// The provider words on one line, from [`CORE_PROVIDER_WORDS`].
fn provider_words(line: &str) -> Vec<&'static str> {
    let lowered = line.to_ascii_lowercase();
    let tokens: Vec<&str> = lowered
        .split(|character: char| !character.is_ascii_alphanumeric())
        .filter(|token| !token.is_empty())
        .collect();
    CORE_PROVIDER_WORDS
        .iter()
        .copied()
        .filter(|word| {
            let phrase: Vec<&str> = word.split(' ').collect();
            tokens
                .windows(phrase.len())
                .any(|window| window == phrase.as_slice())
        })
        .collect()
}

/// The owned-rule patterns one line declares. A pattern is a whole name, so `fn sha256_hex`
/// does not match `fn sha256_hex_bytes`.
fn owned_rule_hits(line: &str) -> Vec<&'static str> {
    OWNED_RULES
        .iter()
        .map(|(pattern, _)| *pattern)
        .filter(|&pattern| spells_whole(line, pattern))
        .collect()
}

/// Whether `line` spells `pattern` as a whole name: no identifier character follows the match.
fn spells_whole(line: &str, pattern: &str) -> bool {
    line.match_indices(pattern).any(|(at, _)| {
        !line[at + pattern.len()..]
            .starts_with(|character: char| character.is_ascii_alphanumeric() || character == '_')
    })
}

/// The single-owner patterns one code line spells. A comment line spells nothing.
fn single_owner_hits(line: &str) -> Vec<&'static str> {
    if line.trim_start().starts_with("//") {
        return Vec::new();
    }
    SINGLE_OWNER_PATTERNS
        .iter()
        .map(|(pattern, _)| *pattern)
        .filter(|&pattern| spells_whole(line, pattern))
        .collect()
}

/// One hit per raw digest call on the line.
fn raw_digest_hits(line: &str) -> Vec<&'static str> {
    vec!["Sha256::digest("; line.matches("Sha256::digest(").count()]
}

/// The destination type names on one code line that appear as whole string literals,
/// except inside a `feature = "..."` attribute.
fn destination_type_hits(line: &str) -> Vec<&'static str> {
    if line.trim_start().starts_with("//") {
        return Vec::new();
    }
    let mut hits = Vec::new();
    let mut rest = line;
    while let Some(open) = rest.find('"') {
        let after = &rest[open + 1..];
        let Some(close) = after.find('"') else {
            break;
        };
        let literal = &after[..close];
        let before = rest[..open].trim_end();
        if !(before.ends_with("feature =") || before.ends_with("feature=")) {
            hits.extend(
                CLI_DESTINATION_TYPE_NAMES
                    .iter()
                    .copied()
                    .filter(|name| *name == literal),
            );
        }
        rest = &after[close + 1..];
    }
    hits
}

/// The lines of production source (from [`non_test_source`]) that call `process::exit`
/// outside the body of the function `entry` opens (`fn main(`). Only code counts: text in comments
/// and strings is neither a call nor a brace.
fn process_exit_outside_main(lines: &[&str], entry: &str) -> Vec<String> {
    let mut violations = Vec::new();
    let mut depth: i64 = 0;
    // Brace depth outside the `fn main` body being read, if one is open.
    let mut main_outer: Option<i64> = None;
    // `fn main(` seen whose body brace has not been read yet.
    let mut main_open = false;
    for line in lines {
        let code = code_only(line);
        if main_outer.is_none() && code.contains(entry) {
            main_open = true;
        }
        if code.contains("process::exit") && main_outer.is_none() && !main_open {
            violations.push(line.trim().to_owned());
        }
        for character in code.chars() {
            match character {
                '{' => {
                    if main_open {
                        main_outer = Some(depth);
                        main_open = false;
                    }
                    depth += 1;
                }
                '}' => {
                    depth -= 1;
                    if main_outer == Some(depth) {
                        main_outer = None;
                    }
                }
                ';' => main_open = false,
                _ => {}
            }
        }
    }
    violations
}

/// `line` with string contents, char literals and a trailing `//` comment removed.
fn code_only(line: &str) -> String {
    let chars: Vec<char> = line.chars().collect();
    let mut code = String::new();
    let mut index = 0;
    while index < chars.len() {
        match chars[index] {
            '"' => {
                index += 1;
                while index < chars.len() && chars[index] != '"' {
                    index += if chars[index] == '\\' { 2 } else { 1 };
                }
                code.push_str("\"\"");
            }
            '\'' if chars.get(index + 2) == Some(&'\'') => {
                index += 3;
                continue;
            }
            '/' if chars.get(index + 1) == Some(&'/') => break,
            character => code.push(character),
        }
        index += 1;
    }
    code
}

#[test]
fn owned_rules_have_one_definition() {
    let root = workspace_root();
    let files = src_files_of_members(&root);
    assert!(!files.is_empty(), "member sources not found");
    let mut measured = count_hits(&root, &files, owned_rule_hits);
    let mut problems = Vec::new();
    for (pattern, owner) in OWNED_RULES {
        let key = format!("{owner} ({pattern})");
        let found = measured.remove(&key).unwrap_or(0);
        if found != 1 {
            problems.push(format!(
                "{key}: the owner must define the rule once; found {found} (missing owner or second definition)"
            ));
        }
    }
    problems.extend(ratchet_problems(
        &measured,
        &ratchet_records(
            OWNED_RULE_LEFTOVERS
                .iter()
                .map(|(pattern, file, count, unit)| (format!("{file} ({pattern})"), *count, *unit)),
        ),
    ));
    assert!(
        problems.is_empty(),
        "a second definition of an owned rule; import the owner instead:\n{}",
        problems.join("\n")
    );
}

#[test]
fn named_constants_are_defined_once() {
    let root = workspace_root();
    let files = src_files_of_members(&root);
    assert!(!files.is_empty(), "member sources not found");
    let measured = count_hits(&root, &files, single_owner_hits);
    let owners = SINGLE_OWNER_PATTERNS.iter().filter_map(|(pattern, owner)| {
        owner.map(|owner| (format!("{owner} ({pattern})"), 1, "the one owner"))
    });
    assert_ratchet(
        "a named constant or literal is defined outside its owner; import the owner, or record the copy in KNOWN_EXCEPTIONS with its step",
        &measured,
        &ratchet_records(owners.chain(recorded_exceptions(SINGLE_OWNER_RULE))),
    );
}

/// The `src` directories of [`NEUTRAL_CRATES`]. A crate that is a workspace member is read from
/// its manifest's directory and a missing `src` is an error, so no neutral crate goes unscanned.
/// A crate that is not a member must be in `planned` (it does not exist yet) and is read from its
/// planned directory, which may be missing until the crate is created.
fn neutral_source_dirs(
    root: &Path,
    members: &[(String, PathBuf)],
    neutral: &[&str],
    planned: &[(&str, &str)],
    is_dir: &dyn Fn(&Path) -> bool,
) -> Result<Vec<PathBuf>, Vec<String>> {
    let mut dirs = Vec::new();
    let mut problems = Vec::new();
    for name in neutral {
        if let Some((_, dir)) = members.iter().find(|(member, _)| member == name) {
            let src = dir.join("src");
            if is_dir(&src) {
                dirs.push(src);
            } else {
                problems.push(format!(
                    "neutral crate `{name}` is a workspace member but {} is not a directory; the provider scan would skip it",
                    relative_path(root, &src)
                ));
            }
        } else if let Some((_, planned_dir)) = planned.iter().find(|(planned, _)| planned == name) {
            // Explicit exception: the crate is planned and not created yet.
            let src = root.join(planned_dir).join("src");
            if is_dir(&src) {
                dirs.push(src);
            }
        } else {
            problems.push(format!(
                "NEUTRAL_CRATES names `{name}`, which is neither a workspace member nor in PLANNED_NEUTRAL_CRATES"
            ));
        }
    }
    if problems.is_empty() {
        Ok(dirs)
    } else {
        Err(problems)
    }
}

#[test]
fn neutral_crates_name_no_provider() {
    let root = workspace_root();
    let members: Vec<(String, PathBuf)> = members()
        .into_iter()
        .map(|member| (member.name, member.dir))
        .collect();
    let dirs = neutral_source_dirs(
        &root,
        &members,
        NEUTRAL_CRATES,
        PLANNED_NEUTRAL_CRATES,
        &|path| path.is_dir(),
    )
    .unwrap_or_else(|problems| panic!("neutral crate scan:\n{}", problems.join("\n")));
    let mut files = Vec::new();
    for src in dirs {
        all_rust_files(&src, &mut files);
    }
    assert!(!files.is_empty(), "neutral crate sources not found");
    let measured = count_hits(&root, &files, provider_words);
    assert_ratchet(
        "a neutral crate names a provider outside its allowlist; reword the line, or record the count with its step",
        &measured,
        &ratchet_records(
            CORE_PROVIDER_ALLOWLIST
                .iter()
                .map(|(file, word, count, unit)| (format!("{file} ({word})"), *count, *unit))
                .chain(recorded_exceptions(NEUTRAL_PROVIDER_RULE)),
        ),
    );
}

#[test]
fn streaming_sha256_starts_only_in_the_digest_owner_or_recorded_sites() {
    let root = workspace_root();
    let files = src_files_of_members(&root);
    let mut measured = count_hits(&root, &files, streaming_digest_hits);
    let owner_prefix = format!("{DIGEST_OWNER} (");
    measured.retain(|key, _| !key.starts_with(&owner_prefix));
    assert_ratchet(
        "Sha256::new() outside the digest owner; start the digest through clyote_core::digest, or record the site in KNOWN_EXCEPTIONS",
        &measured,
        &ratchet_records(recorded_exceptions(STREAMING_DIGEST_RULE).into_iter()),
    );
}

#[test]
fn raw_sha256_digests_stay_at_recorded_sites() {
    let root = workspace_root();
    let mut files = Vec::new();
    for area in [
        "cli",
        "engine",
        "core",
        "sources",
        "destinations",
        "adapters",
        "providers",
    ] {
        source_files(&root.join(area), &mut files);
    }
    let measured = count_hits(&root, &files, raw_digest_hits);
    assert_ratchet(
        "raw Sha256::digest calls outside their recorded sites; use the owner digest helper",
        &measured,
        &ratchet_records(RAW_DIGEST_SITES.iter().map(|(file, count)| {
            (
                format!("{file} (Sha256::digest()"),
                *count,
                "raw digest ratchet",
            )
        })),
    );
}

/// The modules that define the names that carry the product name. A literal there is the
/// definition, not a repeat.
const PRODUCT_NAME_DEFINITIONS: &[&str] =
    &["core/core/src/product.rs", "core/core/src/product/env.rs"];

/// The source areas whose product code the count covers.
const PRODUCT_NAME_AREAS: &[&str] = &["cli/", "engine/", "core/", "providers/", "adapters/"];

/// The executables' names, as a whole literal.
const PRODUCT_BINARY_LITERALS: &[&str] = &[
    "clyote",
    "clyote-ops",
    "clyote-mcp",
    "clyote-transform",
    "clyote-enrich",
];

/// The telemetry prefixes that carry the product name: the namespace and each executable's service
/// name.
const PRODUCT_TELEMETRY_SERVICES: &[&str] = &["-ops", "-transform", "-enrich", "-mcp"];

/// The ceiling of each category of literal that spells a name carrying the product name, outside
/// the defining modules, in the non-test source of the product areas: (category, ceiling, what the
/// literals are, and where the name is defined instead). A ceiling only goes down: a literal that
/// is replaced by its constant lowers it, and a new literal does not raise it.
const PRODUCT_NAME_CEILINGS: &[(&str, usize, &str)] = &[
    (
        "env",
        26,
        "an environment variable name (`clyote_core::product::env`); what is left is prose that names a variable, the JSON pointers of enrich, and the variable of the crate that cannot reach clyote-core",
    ),
    (
        "diagnostic",
        38,
        "a message that quotes a diagnostic code, or the prefix of the codes (`clyote_core::product::diagnostic`); a whole code is a literal that the registry names and `diagnostic_registry` checks, so it is not counted",
    ),
    (
        "header",
        0,
        "an HTTP header name (`clyote_core::product::header`)",
    ),
    (
        "uri",
        0,
        "a resource URI (`clyote_core::product::mcp`, `clyote_core::resource_uri!`)",
    ),
    (
        "document",
        12,
        "a document identifier (`clyote_core::product::document`); what is left is messages that quote it",
    ),
    (
        "telemetry",
        200,
        "an instrument, span or service name (`clyote_core::product::telemetry`, `binary`); each is a literal that the telemetry guard reads",
    ),
    (
        "binary",
        0,
        "an executable's name (`clyote_core::product::binary`)",
    ),
    (
        "stored",
        439,
        "a stored name: a column, table, marker, metadata key, hashed identity or schema extension that users' data already holds, and that keeps its own definition beside its code",
    ),
    (
        "prose",
        224,
        "text that says the product's name or a command line: a message, a hint, a description",
    ),
];

/// The string literals of one line, as written between their quotes. Character literals such as
/// `'"'` are skipped, and an unterminated literal runs to the end of the line.
fn string_literals(line: &str) -> Vec<String> {
    let chars: Vec<char> = line.chars().collect();
    let mut found = Vec::new();
    let mut index = 0;
    while index < chars.len() {
        if chars[index] == '"' {
            let mut end = index + 1;
            while end < chars.len() && chars[end] != '"' {
                end += if chars[end] == '\\' { 2 } else { 1 };
            }
            found.push(chars[index + 1..end.min(chars.len())].iter().collect());
            index = end + 1;
        } else if chars[index] == '\'' && chars.get(index + 2) == Some(&'\'') {
            index += 3;
        } else {
            index += 1;
        }
    }
    found
}

/// Whether `literal` is a telemetry name of the product: `clyote.` or the name of an executable,
/// then `.`, then a lowercase letter.
fn is_product_telemetry_name(literal: &str) -> bool {
    let Some(rest) = literal.strip_prefix("clyote") else {
        return false;
    };
    let rest = PRODUCT_TELEMETRY_SERVICES
        .iter()
        .find_map(|service| rest.strip_prefix(service))
        .unwrap_or(rest);
    rest.strip_prefix('.')
        .and_then(|after| after.chars().next())
        .is_some_and(|first| first.is_ascii_lowercase())
}

/// Whether `literal` is one whole diagnostic code: `CLY-`, then groups of capitals and digits joined
/// by hyphens.
fn is_diagnostic_code(literal: &str) -> bool {
    literal.strip_prefix("CLY-").is_some_and(|groups| {
        groups.split('-').all(|group| {
            !group.is_empty()
                && group
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
        })
    })
}

/// The category of one string literal, from the first rule that matches; `None` when the literal
/// does not spell a name that carries the product name.
fn product_name_category(literal: &str) -> Option<&'static str> {
    let lowered = literal.to_lowercase();
    if literal.contains("CLYOTE_") {
        Some("env")
    } else if literal.contains("CLY-") {
        (!is_diagnostic_code(literal)).then_some("diagnostic")
    } else if lowered.contains("x-clyote-precision") || lowered.contains("x-clyote-scale") {
        Some("stored")
    } else if lowered.contains("x-clyote-") {
        Some("header")
    } else if literal.contains("clyote://") {
        Some("uri")
    } else if literal.contains("clyote/v1") || literal == "clyote-view" {
        Some("document")
    } else if is_product_telemetry_name(literal) {
        Some("telemetry")
    } else if PRODUCT_BINARY_LITERALS.contains(&literal) {
        Some("binary")
    } else if literal.contains("_clyote") || literal.contains("clyote_") {
        Some("stored")
    } else if lowered.contains("clyote") {
        Some("prose")
    } else {
        None
    }
}

/// The categories of the literals of one line that spell a name carrying the product name. A line
/// that names the table prefix keeps the default prefix with the stored names. Comment lines have
/// none.
fn product_name_hits(line: &str) -> Vec<&'static str> {
    if line.trim_start().starts_with("//") {
        return Vec::new();
    }
    let table_prefix = line.contains("table_prefix") || line.contains("TABLE_PREFIX");
    string_literals(line)
        .iter()
        .filter_map(|literal| product_name_category(literal))
        .map(|category| {
            if table_prefix && matches!(category, "binary" | "prose") {
                "stored"
            } else {
                category
            }
        })
        .collect()
}

/// The literals per category in the product code outside the defining modules. A literal `clyote`
/// in an adapter or provider is the default table prefix, a stored name, and counts as one.
fn product_name_counts(root: &Path) -> BTreeMap<&'static str, usize> {
    let files = src_files_of_members(root);
    assert!(!files.is_empty(), "member sources not found");
    let mut counts: BTreeMap<&'static str, usize> = PRODUCT_NAME_CEILINGS
        .iter()
        .map(|(category, _, _)| (*category, 0))
        .collect();
    for (key, count) in count_hits(root, &files, product_name_hits) {
        let (file, hit) = key.rsplit_once(" (").expect("a key is `file (hit)`");
        let hit = hit.trim_end_matches(')');
        if !PRODUCT_NAME_AREAS.iter().any(|area| file.starts_with(area))
            || PRODUCT_NAME_DEFINITIONS.contains(&file)
        {
            continue;
        }
        let category = if hit == "binary"
            && (file.starts_with("adapters/") || file.starts_with("providers/"))
        {
            "stored"
        } else {
            hit
        };
        *counts
            .get_mut(category)
            .unwrap_or_else(|| panic!("category {category} has no ceiling")) += count;
    }
    counts
}

/// The ceiling of each category of literal that spells the product's first name in product code:
/// every one is zero. The first name is a hard cut: nothing reads it as an alias and nothing
/// spells it.
const LEGACY_NAME_CEILINGS: &[(&str, usize, &str)] = &[
    ("env", 0, "an environment variable of the first name"),
    (
        "diagnostic",
        0,
        "a diagnostic code or prefix of the first name",
    ),
    ("header", 0, "an HTTP header of the first name"),
    ("uri", 0, "a resource URI of the first name"),
    (
        "document",
        0,
        "a document identifier or kind of the first name",
    ),
    (
        "telemetry",
        0,
        "an instrument, span or service name of the first name",
    ),
    (
        "stored",
        0,
        "a stored name of the first name: a column, area, table, marker, metadata key or hash seed",
    ),
    ("prose", 0, "any other text that says the first name"),
];

/// The product's first name. Built from pieces: no file but the ones allowed to spell it may.
fn first_name() -> String {
    ["run", "nel"].concat()
}

/// The diagnostic prefix of the first name, built from pieces for the same reason.
fn first_diagnostic_prefix() -> String {
    ["RN", "L-"].concat()
}

/// Whether `literal` is a telemetry name of the first name: it, or one of its executables, then
/// `.`, then a lowercase letter.
fn is_legacy_telemetry_name(literal: &str, first: &str) -> bool {
    let Some(rest) = literal.strip_prefix(first) else {
        return false;
    };
    let rest = PRODUCT_TELEMETRY_SERVICES
        .iter()
        .find_map(|service| rest.strip_prefix(service))
        .unwrap_or(rest);
    rest.strip_prefix('.')
        .and_then(|after| after.chars().next())
        .is_some_and(|letter| letter.is_ascii_lowercase())
}

/// The category of one string literal that spells the first name; `None` when it does not.
fn legacy_name_category(literal: &str) -> Option<&'static str> {
    let first = first_name();
    let lowered = literal.to_lowercase();
    if literal.contains(&format!("{}_", first.to_uppercase())) {
        Some("env")
    } else if literal.contains(&first_diagnostic_prefix()) {
        Some("diagnostic")
    } else if lowered.contains(&format!("x-{first}-")) {
        Some("header")
    } else if literal.contains(&format!("{first}://")) {
        Some("uri")
    } else if literal.contains(&format!("{first}/v1")) || literal.contains(&format!("{first}-view"))
    {
        Some("document")
    } else if is_legacy_telemetry_name(literal, &first) {
        Some("telemetry")
    } else if literal.contains(&format!("_{first}")) || literal.contains(&format!("{first}_")) {
        Some("stored")
    } else if lowered.contains(&first) {
        Some("prose")
    } else {
        None
    }
}

/// The categories of the literals of one line that spell the first name. Comment lines have none:
/// the repository hygiene rule reads those.
fn legacy_name_hits(line: &str) -> Vec<&'static str> {
    if line.trim_start().starts_with("//") {
        return Vec::new();
    }
    string_literals(line)
        .iter()
        .filter_map(|literal| legacy_name_category(literal))
        .collect()
}

/// The literals per category in the product code that spell the first name.
fn legacy_name_counts(root: &Path) -> BTreeMap<&'static str, usize> {
    let files = src_files_of_members(root);
    assert!(!files.is_empty(), "member sources not found");
    let mut counts: BTreeMap<&'static str, usize> = LEGACY_NAME_CEILINGS
        .iter()
        .map(|(category, _, _)| (*category, 0))
        .collect();
    for (key, count) in count_hits(root, &files, legacy_name_hits) {
        let (file, hit) = key.rsplit_once(" (").expect("a key is `file (hit)`");
        let hit = hit.trim_end_matches(')');
        if !PRODUCT_NAME_AREAS.iter().any(|area| file.starts_with(area)) {
            continue;
        }
        *counts
            .get_mut(hit)
            .unwrap_or_else(|| panic!("category {hit} has no ceiling")) += count;
    }
    counts
}

#[test]
fn product_names_are_defined_once() {
    let counts = product_name_counts(&workspace_root());
    let mut problems = Vec::new();
    for (category, ceiling, what) in PRODUCT_NAME_CEILINGS {
        let found = counts[category];
        if found > *ceiling {
            problems.push(format!(
                "{category}: {found} literals, ceiling {ceiling} ({what}). A name that carries the product name is \
                 defined once, in core/core/src/product.rs (and product/env.rs for the variables), and used by path; \
                 do not raise the ceiling"
            ));
        } else if found < *ceiling {
            problems.push(format!(
                "{category}: {found} literals, ceiling {ceiling}: lower PRODUCT_NAME_CEILINGS[{category}] from {ceiling} to {found}"
            ));
        }
    }
    let legacy = legacy_name_counts(&workspace_root());
    for (category, ceiling, what) in LEGACY_NAME_CEILINGS {
        let found = legacy[category];
        if found > *ceiling {
            problems.push(format!(
                "first name, {category}: {found} literals, ceiling {ceiling} ({what}). The first name is a hard cut: \
                 product code does not spell it"
            ));
        } else if found < *ceiling {
            problems.push(format!(
                "first name, {category}: {found} literals, ceiling {ceiling}: lower LEGACY_NAME_CEILINGS[{category}] from {ceiling} to {found}"
            ));
        }
    }
    assert!(
        problems.is_empty(),
        "literals that spell a name carrying the product name, outside core/core/src/product.rs and product/env.rs, or the first name:\n{}",
        problems.join("\n")
    );
}

#[test]
fn legacy_name_scanner_sorts_literals_into_categories() {
    let first = first_name();
    let upper = first.to_uppercase();
    let prefix = first_diagnostic_prefix();
    let cases: Vec<(String, Vec<&str>)> = vec![
        (format!(r#"std::env::var("{upper}_QUIET")"#), vec!["env"]),
        (
            format!(r#"let code = "{prefix}LOG-LEVEL-INVALID";"#),
            vec!["diagnostic"],
        ),
        (
            format!(r#"let key = "X-{}-Token";"#, first.to_uppercase()),
            vec!["header"],
        ),
        (format!(r#"let key = "x-{first}-scale";"#), vec!["header"]),
        (format!(r#"uri: "{first}://docs/guide","#), vec!["uri"]),
        (format!(r#"api_version: "{first}/v1","#), vec!["document"]),
        (format!(r#"let kind = "{first}-view";"#), vec!["document"]),
        (
            format!(r#"observed("{first}.run.records")"#),
            vec!["telemetry"],
        ),
        (
            format!(r#"telemetry::command("{first}-ops.gc", run)"#),
            vec!["telemetry"],
        ),
        (format!(r#"let table = "_{first}_state";"#), vec!["stored"]),
        (format!(r#"let area = "_{first}";"#), vec!["stored"]),
        (format!(r#"let marker = ".{first}-tmp";"#), vec!["prose"]),
        (format!(r#"let name = "{first}";"#), vec!["prose"]),
        (
            format!(r#"let a = "{upper}_LOG_LEVEL"; let b = "{prefix}";"#),
            vec!["env", "diagnostic"],
        ),
        (format!("// \"{upper}_QUIET\" in a comment"), vec![]),
        (
            r#"let current = "CLYOTE_QUIET"; let code = "CLY-LOG-LEVEL-INVALID";"#.to_owned(),
            vec![],
        ),
        (r#"let other = "a name without it";"#.to_owned(), vec![]),
    ];
    for (line, expected) in &cases {
        assert_eq!(
            legacy_name_hits(line).as_slice(),
            expected.as_slice(),
            "the categories of {line}"
        );
    }
    assert_eq!(
        LEGACY_NAME_CEILINGS
            .iter()
            .map(|(category, _, _)| *category)
            .collect::<BTreeSet<_>>()
            .len(),
        LEGACY_NAME_CEILINGS.len(),
        "each category has one ceiling"
    );
    assert!(
        LEGACY_NAME_CEILINGS
            .iter()
            .all(|(_, ceiling, _)| *ceiling == 0),
        "the first name has no allowance"
    );
}

#[test]
fn product_name_scanner_sorts_literals_into_categories() {
    let cases: &[(&str, &[&str])] = &[
        (r#"std::env::var("CLYOTE_QUIET")"#, &["env"]),
        (r#"code: "CLY-LOG-LEVEL-INVALID","#, &[]),
        (
            r#"eprintln!("CLY-LOG-LEVEL-INVALID: {name} refused");"#,
            &["diagnostic"],
        ),
        (r#"line.starts_with("CLY-MANIFEST-")"#, &["diagnostic"]),
        (r#"let key = "X-Clyote-Token";"#, &["header"]),
        (r#"property["x-clyote-scale"] = 1;"#, &["stored"]),
        (r#"uri: "clyote://docs/guide","#, &["uri"]),
        (r#"api_version: "clyote/v1","#, &["document"]),
        (
            r#"telemetry::command("clyote.ops.gc", run)"#,
            &["telemetry"],
        ),
        (r#"observed("clyote.run.records")"#, &["telemetry"]),
        (r#"let name = "clyote-transform";"#, &["binary"]),
        (r#"let table = "_clyote_state";"#, &["stored"]),
        (r#"let marker = ".clyote-tmp";"#, &["prose"]),
        (
            r#"Problem::refused("Clyote does not accept this")"#,
            &["prose"],
        ),
        (
            r#"let prefix = table_prefix.unwrap_or("clyote");"#,
            &["stored"],
        ),
        (
            r#"let a = "CLYOTE_LOG_LEVEL"; let b = "CLY-";"#,
            &["env", "diagnostic"],
        ),
        ("// \"CLYOTE_QUIET\" in a comment", &[]),
        (r#"let quote = '"'; let name = "clyote";"#, &["binary"]),
        (r#"let other = "a name without it";"#, &[]),
        (r#"let near = "clyote-opsx.gc";"#, &["prose"]),
    ];
    for (line, expected) in cases {
        assert_eq!(
            product_name_hits(line).as_slice(),
            *expected,
            "the categories of {line}"
        );
    }
    assert_eq!(
        PRODUCT_NAME_CEILINGS
            .iter()
            .map(|(category, _, _)| *category)
            .collect::<BTreeSet<_>>()
            .len(),
        PRODUCT_NAME_CEILINGS.len(),
        "each category has one ceiling"
    );
}

#[test]
fn process_exit_only_inside_main() {
    let root = workspace_root();
    let mut violations = Vec::new();
    for member in members() {
        let mut files = Vec::new();
        for dir in ["src", "benches", "examples"] {
            let path = member.dir.join(dir);
            if path.is_dir() {
                source_files(&path, &mut files);
            }
        }
        let test_only = test_only_files(&files);
        for file in files.iter().filter(|file| !test_only.contains(*file)) {
            let source = fs::read_to_string(file).unwrap();
            let relative = relative_path(&root, file);
            // `clyote-mcp` has no `main` of its own to return to when it runs inside `clyote`: the
            // whole of its process is `run`, where a termination signal ends it.
            let entry = if relative == "cli/mcp/src/lib.rs" {
                "fn run("
            } else {
                "fn main("
            };
            for line in process_exit_outside_main(&non_test_source(&source), entry) {
                violations.push(format!("{relative}: {line}"));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "process::exit outside fn main; return an error to main and exit there:\n{}",
        violations.join("\n")
    );
}

#[test]
fn cli_logic_names_no_destination_type() {
    let root = workspace_root();
    let mut files = Vec::new();
    source_files(&root.join("cli/extract/src"), &mut files);
    assert!(!files.is_empty(), "CLI sources not found");
    files.retain(|file| {
        let relative = relative_path(&root, file);
        relative != "cli/extract/src/lib.rs"
            && relative != "cli/extract/src/runtimes.rs"
            && !relative.starts_with("cli/extract/src/runtimes/")
    });
    let measured = count_hits(&root, &files, destination_type_hits);
    assert_ratchet(
        "CLI logic spells a destination type; select it through the runtime registry, or record the count with its unit",
        &measured,
        &ratchet_records(
            CLI_TYPE_LITERAL_ALLOWLIST
                .iter()
                .map(|(file, name, count, unit)| (format!("{file} ({name})"), *count, *unit)),
        ),
    );
}

#[test]
fn provider_scanner_flags_a_provider_word() {
    assert_eq!(
        provider_words("let bucket = gcs_bucket; // Cloud_Run"),
        vec!["gcs", "cloud run"]
    );
    assert!(provider_words("let gcsx = fakes3_text;").is_empty());
}

#[test]
fn owned_rule_scanner_flags_a_second_definition() {
    assert_eq!(
        owned_rule_hits("pub fn sha256_hex(bytes: &[u8]) -> String {"),
        vec!["fn sha256_hex"]
    );
    assert_eq!(
        owned_rule_hits("fn is_sha256_hex(value: &str) -> bool {"),
        vec!["fn is_sha256_hex"]
    );
    assert!(owned_rule_hits("fn sha256_hex_bytes() {}").is_empty());
}

#[test]
fn single_owner_scanner_flags_a_copy_and_skips_comments() {
    assert_eq!(
        single_owner_hits("pub const MAX_OBJECT_BYTES: usize = 1;"),
        vec!["const MAX_OBJECT_BYTES"]
    );
    assert!(
        single_owner_hits("const MAX_OBJECT_BYTES_LIMIT: usize = 1;").is_empty(),
        "a longer name is another name"
    );
    assert_eq!(
        single_owner_hits("const PREFIX: &str = \"bigquery-commits\";"),
        vec!["\"bigquery-commits\""]
    );
    assert!(
        single_owner_hits("/// the \"bigquery-commits\" prefix").is_empty(),
        "a comment spells nothing"
    );
}

#[test]
fn streaming_digest_scanner_counts_each_call() {
    assert_eq!(
        streaming_digest_hits("let mut a = Sha256::new(); let b = sha2::Sha256::new();").len(),
        2
    );
    assert!(streaming_digest_hits("// Sha256::new() starts a stream").is_empty());
}

#[test]
fn raw_digest_scanner_counts_each_call() {
    assert_eq!(
        raw_digest_hits("let d = hex::encode(sha2::Sha256::digest(a)) + &Sha256::digest(b);").len(),
        2
    );
}

#[test]
fn process_exit_scanner_separates_main_from_other_code() {
    let helper = "fn helper() {\n    std::process::exit(3);\n}\n";
    assert_eq!(
        process_exit_outside_main(&non_test_source(helper), "fn main(").len(),
        1
    );
    let in_main = "fn main() {\n    std::process::exit(2);\n}\n";
    assert!(process_exit_outside_main(&non_test_source(in_main), "fn main(").is_empty());
    let in_closure = "fn main() {\n    let stop = || {\n        std::process::exit(4);\n    };\n    stop();\n}\n";
    assert!(process_exit_outside_main(&non_test_source(in_closure), "fn main(").is_empty());
    let after_main = "fn main() {\n}\nfn after() {\n    process::exit(5);\n}\n";
    assert_eq!(
        process_exit_outside_main(&non_test_source(after_main), "fn main(").len(),
        1
    );
    let comment = "/// Commands return codes instead of `std::process::exit`.\nfn doc() {}\n";
    assert!(process_exit_outside_main(&non_test_source(comment), "fn main(").is_empty());
}

#[test]
fn cli_literal_scanner_flags_a_type_name_not_a_feature() {
    assert_eq!(destination_type_hits("let kind = \"gcs\";"), vec!["gcs"]);
    assert!(destination_type_hits("#[cfg(feature = \"gcs\")]").is_empty());
}

#[test]
fn ratchet_scanner_flags_changed_new_and_stale_entries() {
    let measured = BTreeMap::from([("a (gcs)".to_owned(), 2), ("b (s3)".to_owned(), 1)]);
    let recorded = BTreeMap::from([
        ("a (gcs)".to_owned(), (1, "18-x")),
        ("c (iceberg)".to_owned(), (1, "18-y")),
    ]);
    assert_eq!(ratchet_problems(&measured, &recorded).len(), 3);
}

#[test]
fn test_only_scanner_reads_cfg_test_and_path_declarations() {
    let declarations =
        module_declarations("#[cfg(test)]\nmod tests;\n#[path = \"x.rs\"]\nmod x;\nmod plain;\n");
    assert_eq!(
        declarations,
        vec![
            ("tests".to_owned(), None, true),
            ("x".to_owned(), Some("x.rs".to_owned()), false),
            ("plain".to_owned(), None, false),
        ]
    );
}

#[test]
fn weak_dependency_features_do_not_activate_an_optional_dependency() {
    let runtime = fixture_member(
        "clyote-runtime",
        r#"
[package]
name = "clyote-runtime"
[features]
default = []
a_otel = ["clyote-pubsub?/otel"]
events = ["dep:clyote-pubsub"]
[dependencies]
clyote-pubsub = { path = "../clyote-pubsub", optional = true, default-features = false }
"#,
    );
    let publisher = fixture_member(
        "clyote-pubsub",
        r#"
[package]
name = "clyote-pubsub"
[features]
default = []
otel = ["dep:clyote-http"]
[dependencies]
clyote-http = { path = "../clyote-http", optional = true }
"#,
    );
    let members = [runtime.clone(), publisher.clone()];
    let excluded = reached_with_features_excluding(&members, RUNTIME, &["events"]);
    assert!(!excluded.contains("clyote-pubsub"));
    assert!(!excluded.contains(HTTP_CRATE));
    assert!(
        reached_with_features(&members, RUNTIME).contains(HTTP_CRATE),
        "a weak feature applies when its dependency is activated later"
    );
    assert!(
        reached_with_features_excluding(&members, RUNTIME, &["unrelated"]).contains(HTTP_CRATE),
        "a pending weak feature is applied when a later feature activates the dependency"
    );
    let strong = Member {
        manifest: runtime
            .manifest
            .replace("clyote-pubsub?/otel", "clyote-pubsub/otel"),
        ..runtime
    };
    assert!(
        reached_with_features_excluding(&[strong, publisher], RUNTIME, &["events"])
            .contains(HTTP_CRATE),
        "a strong feature reference activates its dependency"
    );
}

// The split of `clyote-core` into a contract and the manifest interpreter.
//
// `clyote-core` holds the manifest interpreter and a contract (commit protocol, destinations,
// execution ports and the run engine, mapping, dedup, documents). Clyote Transform must not compile the
// interpreter, so the plan cuts the crate in two: the contract becomes its own crate and
// `clyote-core` keeps the interpreter. The plan, its cycles (C1 to C11) and its measurements are
// in docs/architecture/ (the core-split notes). Two ratchets keep the cut cheap while it is
// prepared:
//
// 1. `contract_files_reach_the_interpreter_only_at_recorded_sites` lists every module of
//    `core/core/src` on one side (SPLIT_CONTRACT or SPLIT_INTERPRETER) and counts the paths a
//    contract file names that resolve into an interpreter module, by (contract module,
//    interpreter module) pair. A count may only go down. The goal is an empty table.
// 2. `transform_chain_names_only_recorded_core_modules` records the `clyote_core::<item>` paths the
//    crates that the Clyote Transform binary links name. A new one fails: Clyote Transform depends on less of the core.
//
// Run both with `cargo test -p clyote-extract --test architecture split`. When a count drops, lower the
// number in CONTRACT_TO_INTERPRETER (or delete the row at 0); when a new row or a higher count
// appears, move the reference to the contract side instead of recording it.

/// Modules of `clyote-core` that move to the contract crate, as `::` paths from the crate root. A
/// module belongs to the longest list entry that is its path or a prefix of it.
const SPLIT_CONTRACT: &[&str] = &[
    "downstream_trigger",
    "hmac_sha2",
    "postgres_contract",
    "security_hardening",
    "serve_auth",
    "serve_contract",
    "adapters",
    "attachments",
    "calendar",
    "candidate",
    "commit",
    "config_versions",
    "cursor_notes",
    "date_partitioning",
    "dedup",
    "destinations",
    "diagnostic_registry",
    "diagnostics",
    "digest",
    "document",
    "documents",
    "egress",
    "events",
    "execution::bounded_json",
    "execution::continuation",
    "execution::database_cursor",
    "execution::destination_secret",
    "execution::error",
    "execution::execute_commit",
    "execution::execute_commit_entry",
    "execution::execute_repair",
    "execution::request_observer",
    "execution::execute_publish",
    "execution::grpc_port",
    "execution::lease",
    "execution::limits",
    "execution::memory",
    "execution::native_metadata",
    "execution::numeric_identity",
    "execution::ports",
    "execution::preparation",
    "execution::profile",
    "execution::replaced",
    "execution::response_probe",
    "execution::runner::report",
    "execution::safe_url",
    "execution::schema_observation",
    "execution::secret_class",
    "execution::secret_refs",
    "execution::source_message",
    "execution::stream_outputs",
    "execution::unanswered",
    "expression",
    "file_download",
    "home",
    "ignored_streams",
    "insecure_http",
    "interval",
    "maintenance",
    "load::destination_settings",
    "load::object_destination",
    "load::record_as",
    "load::source_family",
    "load::source_records",
    "load::pipeline_document",
    "load::values",
    "mapping",
    "more_pages",
    "notify",
    "object_failure",
    "official",
    "output_contract",
    "overlay",
    "parallel",
    "partition_retry",
    "product",
    "protect",
    "pycompat",
    "quality",
    "execution::quality_sink",
    "raw_names",
    "run_progress",
    "secret_paths",
    "schema_drift",
    "secrets",
    "settings",
    "source_identity",
    "sources",
    "strict_json",
    "telemetry",
    "template_engine",
    "time",
    "transform",
    "stderr",
];

/// Modules of `clyote-core` that stay in the manifest interpreter. `load`, `validation` and
/// `execution::plan` mix both halves today; they count as interpreter until their halves split
/// (steps 3 and 4 of the plan), so the references the run engine and the loaders make into them
/// are the cycles still to break.
const SPLIT_INTERPRETER: &[&str] = &[
    "native_manifest",
    "protobuf",
    "recording",
    "authoring",
    "components",
    "files",
    "execution::auth",
    "execution::budget",
    "execution::compile",
    "execution::compile_async",
    "execution::compile_common",
    "execution::compile_groups",
    "execution::compile_properties",
    "execution::freshness",
    "execution::compile_recovery",
    "execution::credentials",
    "execution::compile_router",
    "execution::compile_selection",
    "execution::quality_plan",
    "execution::compile_transformations",
    "execution::concurrency",
    "execution::conditional_get",
    "execution::cursor",
    "execution::cursor_boundary",
    "execution::cursor_meaning",
    "execution::decode",
    "execution::download_origin",
    "execution::extractor",
    "execution::file_stage",
    "execution::hidden_parents",
    "execution::insecure_guard",
    "execution::pagination",
    "execution::plan",
    "execution::progress_check",
    "execution::protect_plan",
    "execution::repair_defaults",
    "execution::repair_range",
    "execution::request",
    "execution::request_concurrency",
    "execution::requester_transport",
    "execution::retry",
    "execution::run_secrets",
    "execution::runner",
    "execution::schema_fixes",
    "execution::source_adapter",
    "execution::source_job",
    "execution::source_records",
    "execution::streaming_read",
    "execution::streaming_webhook",
    "execution::sync_token",
    "execution::transform",
    "execution::window_progress",
    "extensions",
    "fuzz_api",
    "load",
    "manifest",
    "partial",
    "clyote_template",
    "stream_refusal",
    "streaming",
    "validation",
];

/// Modules that only declare and re-export (`crate` is `lib.rs`). Neither side owns them; the
/// split replaces them. A path through one is followed to the module that defines the item.
const SPLIT_FACADES: &[&str] = &["crate", "execution"];

/// Paths that contract files name in interpreter modules: (contract module, interpreter module,
/// count). Every row must go to zero before the contract moves to its own crate.
const CONTRACT_TO_INTERPRETER: &[(&str, &str, usize)] = &[
    ("commit", "execution::plan", 2),
    ("commit", "load", 2),
    ("destinations", "load", 1),
    ("execution::continuation", "execution::pagination", 1),
    ("execution::continuation", "execution::plan", 3),
    ("execution::continuation", "execution::request", 1),
    ("execution::database_cursor", "execution::runner", 1),
    ("execution::execute_commit", "execution::cursor", 3),
    ("execution::execute_commit", "execution::plan", 3),
    ("execution::execute_commit", "execution::runner", 2),
    ("execution::execute_commit_entry", "execution::plan", 1),
    ("execution::execute_repair", "execution::plan", 2),
    ("execution::execute_repair", "execution::repair_range", 2),
    ("execution::execute_publish", "execution::plan", 2),
    ("execution::execute_publish", "execution::runner", 2),
    ("execution::request_observer", "execution::plan", 1),
    ("execution::memory", "execution::plan", 1),
    ("execution::native_metadata", "execution::plan", 1),
    ("execution::preparation", "execution::plan", 1),
    ("execution::stream_outputs", "execution::cursor", 1),
    ("execution::stream_outputs", "execution::hidden_parents", 1),
    ("execution::stream_outputs", "execution::plan", 7),
    ("interval", "validation", 2),
    ("load::object_destination", "load", 1),
    ("load::source_family", "load", 3),
    // The value check runs on the config a manifest's `config_normalization` leaves.
    ("load::pipeline_document", "load", 2),
    ("sources", "execution::plan", 3),
    ("sources", "execution::runner", 2),
];

/// Members that the Clyote Transform binary links, by path. They may name only the `clyote_core` modules
/// in [`CLYOTE_TRANSFORM_CHAIN_CORE_ITEMS`].
const CLYOTE_TRANSFORM_CHAIN_CRATES: &[&str] = &[
    "cli/transform",
    "adapters/files",
    "adapters/clyote-view",
    "adapters/local",
    "providers/gcp/gcs",
    "core/runtime",
    "core/formats",
    "adapters/iceberg",
];

/// The `clyote_core::<module or item>` paths those members name today.
const CLYOTE_TRANSFORM_CHAIN_CORE_ITEMS: &[&str] = &[
    "clyote_core::CommitGranularity",
    "clyote_core::Diagnostic",
    "clyote_core::LoadScope",
    "clyote_core::StageInput",
    "clyote_core::ValidatedConfiguration",
    "clyote_core::ValidationFailure",
    "clyote_core::adapters",
    "clyote_core::attachments",
    "clyote_core::candidate",
    "clyote_core::commit",
    "clyote_core::config_versions",
    "clyote_core::date_partitioning",
    "clyote_core::dedup",
    "clyote_core::destinations",
    "clyote_core::diagnostic",
    "clyote_core::diagnostic_explain_line",
    "clyote_core::diagnostic_hint_lines",
    "clyote_core::diagnostic_registry",
    "clyote_core::diagnostic_stderr_text",
    "clyote_core::documents",
    "clyote_core::digest",
    "clyote_core::downstream_trigger",
    "clyote_core::dynamic_message",
    "clyote_core::err",
    "clyote_core::errln",
    "clyote_core::events",
    "clyote_core::execution",
    "clyote_core::file_download",
    // A local store and a configuration name are read from the folder on this machine.
    "clyote_core::home",
    "clyote_core::load_pipeline",
    "clyote_core::load_pipeline_with_family",
    "clyote_core::load_stage",
    "clyote_core::maintenance",
    "clyote_core::mapping",
    "clyote_core::object_failure",
    // A service tells itself and its children to download no published source. The load of a
    // Pipeline links the module anyway.
    "clyote_core::official",
    "clyote_core::output_contract",
    "clyote_core::parse_strict_json",
    "clyote_core::parse_written_json",
    "clyote_core::product",
    "clyote_core::raw_names",
    "clyote_core::read_document_value",
    "clyote_core::read_pipeline_limits",
    "clyote_core::read_pipeline_transport",
    "clyote_core::read_stage_limits",
    // A sample's record holds a digest of the source manifest its Pipeline names.
    "clyote_core::resolve_pipeline_blocks",
    "clyote_core::secrets",
    "clyote_core::serve_auth",
    "clyote_core::serve_contract",
    // The telemetry of a process reads the folder's `settings.yaml`.
    "clyote_core::settings",
    "clyote_core::sources",
    "clyote_core::stage_inputs",
    "clyote_core::telemetry",
    "clyote_core::time",
    "clyote_core::transform",
    "clyote_core::word_stderr_for_people",
];

/// Crates of [`NEUTRAL_CRATES`] that are planned and may have no directory yet: (crate name,
/// source directory from the workspace root). Once the crate is a workspace member its manifest
/// decides the directory, and a missing `src` fails the scan.
const PLANNED_NEUTRAL_CRATES: &[(&str, &str)] = &[("clyote-contract", "core/contract")];

/// The side of the split a module belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SplitSide {
    Contract,
    Interpreter,
}

/// The module lists of one split; the real one is [`SPLIT_LISTS`].
#[derive(Clone, Copy)]
struct SplitLists<'a> {
    contract: &'a [&'a str],
    interpreter: &'a [&'a str],
    facades: &'a [&'a str],
}

const SPLIT_LISTS: SplitLists<'static> = SplitLists {
    contract: SPLIT_CONTRACT,
    interpreter: SPLIT_INTERPRETER,
    facades: SPLIT_FACADES,
};

fn module_is_under(module: &str, prefix: &str) -> bool {
    module == prefix
        || module
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with("::"))
}

impl<'a> SplitLists<'a> {
    /// The side of `module` and the list entry that decided it, or `None` for a facade and for a
    /// module no entry covers (see [`SplitLists::undesignated`]).
    fn designation(&self, module: &str) -> Option<(SplitSide, &'a str)> {
        let best = |list: &[&'a str]| {
            list.iter()
                .copied()
                .filter(|prefix| module_is_under(module, prefix))
                .max_by_key(|prefix| prefix.len())
        };
        match (best(self.contract), best(self.interpreter)) {
            (Some(contract), Some(interpreter)) if contract.len() > interpreter.len() => {
                Some((SplitSide::Contract, contract))
            }
            (_, Some(interpreter)) => Some((SplitSide::Interpreter, interpreter)),
            (Some(contract), None) => Some((SplitSide::Contract, contract)),
            (None, None) => None,
        }
    }

    fn is_facade(&self, module: &str) -> bool {
        self.facades.contains(&module)
    }

    /// Modules that are neither a facade nor covered by a list entry, and list entries that cover
    /// no module.
    fn undesignated(&self, modules: &BTreeSet<String>) -> Vec<String> {
        let mut problems = Vec::new();
        for module in modules {
            if self.designation(module).is_none() && !self.is_facade(module) {
                problems.push(format!(
                    "module `{module}` is on no side of the core split; add it to SPLIT_CONTRACT or SPLIT_INTERPRETER"
                ));
            }
        }
        for entry in self.contract.iter().chain(self.interpreter) {
            if !modules.iter().any(|module| module_is_under(module, entry)) {
                problems.push(format!(
                    "split list entry `{entry}` names no module of clyote-core; remove or rename it"
                ));
            }
        }
        for entry in self.facades {
            if !modules.contains(*entry) {
                problems.push(format!(
                    "split facade `{entry}` names no module of clyote-core; remove or rename it"
                ));
            }
        }
        problems
    }
}

/// A path a source file names, and the line it is on.
#[derive(Clone, Debug)]
struct NamedPath {
    segments: Vec<String>,
    name: String,
    line: usize,
}

/// Every path in the production code of `source`: each leaf of each `use` (with the name it
/// binds, `*` for a glob) and each inline path that starts with one of `inline_roots`.
fn named_paths(source: &str, inline_roots: &[&str]) -> (Vec<NamedPath>, Vec<NamedPath>) {
    let mut text = String::new();
    let mut starts: Vec<(usize, usize)> = Vec::new();
    let line_numbers = {
        let mut starts_of_lines = Vec::new();
        let mut offset = 0;
        for line in source.split_inclusive('\n') {
            starts_of_lines.push(offset);
            offset += line.len();
        }
        starts_of_lines
    };
    for line in non_test_source(source) {
        let offset = line.as_ptr() as usize - source.as_ptr() as usize;
        let number = line_numbers.partition_point(|start| *start <= offset);
        starts.push((text.len(), number));
        text.push_str(&code_only(line));
        text.push('\n');
    }
    let line_at = |position: usize| {
        let index = starts.partition_point(|(start, _)| *start <= position);
        starts
            .get(index.wrapping_sub(1))
            .map_or(0, |(_, line)| *line)
    };
    let chars: Vec<char> = text.chars().collect();
    let positions: Vec<usize> = text.char_indices().map(|(at, _)| at).collect();
    let identifier = |character: char| character.is_ascii_alphanumeric() || character == '_';
    let mut uses = Vec::new();
    let mut blanked: Vec<char> = chars.clone();
    let mut index = 0;
    while index < chars.len() {
        let is_keyword = chars[index..].starts_with(&['u', 's', 'e'])
            && chars.get(index + 3).is_some_and(|c| c.is_whitespace())
            && (index == 0
                || !(identifier(chars[index - 1]) || matches!(chars[index - 1], ':' | '.' | '#')));
        if !is_keyword {
            index += 1;
            continue;
        }
        let mut depth = 0_i32;
        let mut end = index + 3;
        while end < chars.len() {
            match chars[end] {
                '{' => depth += 1,
                '}' => depth -= 1,
                ';' if depth <= 0 => break,
                _ => {}
            }
            end += 1;
        }
        let mut leaves = Vec::new();
        let mut at = index + 3;
        parse_use_tree(&chars[..end.min(chars.len())], &mut at, &[], &mut leaves);
        uses.extend(leaves.into_iter().map(|(segments, name, at)| NamedPath {
            segments,
            name,
            line: line_at(positions[at.saturating_sub(1).min(positions.len() - 1)]),
        }));
        for slot in &mut blanked[index..end.min(chars.len())] {
            *slot = ' ';
        }
        index = end;
    }
    let mut inline = Vec::new();
    let mut index = 0;
    while index < blanked.len() {
        let starts_path = inline_roots.iter().any(|root| {
            let root: Vec<char> = root.chars().collect();
            blanked[index..].starts_with(&root)
                && blanked[index + root.len()..].starts_with(&[':', ':'])
                && (index == 0 || !(identifier(blanked[index - 1]) || blanked[index - 1] == ':'))
        });
        if !starts_path {
            index += 1;
            continue;
        }
        let mut leaves = Vec::new();
        let mut at = index;
        parse_use_tree(&blanked, &mut at, &[], &mut leaves);
        inline.extend(leaves.into_iter().map(|(segments, name, _)| NamedPath {
            segments,
            name,
            line: line_at(positions[index]),
        }));
        index = at.max(index + 1);
    }
    (uses, inline)
}

/// Reads one `use` tree (`a::b::{c, d as e, f::*}`) from `chars[*at..]` below `prefix`, pushing
/// each leaf as its full path and the name it binds. Stops at the first character that is not
/// part of a tree; a path that ends there (for instance before `<` or `(`) is a leaf too.
fn parse_use_tree(
    chars: &[char],
    at: &mut usize,
    prefix: &[String],
    leaves: &mut Vec<(Vec<String>, String, usize)>,
) {
    let identifier = |character: char| character.is_ascii_alphanumeric() || character == '_';
    let skip_space = |at: &mut usize| {
        while chars.get(*at).is_some_and(|c| c.is_whitespace()) {
            *at += 1;
        }
    };
    let mut path = prefix.to_vec();
    loop {
        skip_space(at);
        match chars.get(*at) {
            Some('{') => {
                *at += 1;
                loop {
                    skip_space(at);
                    if chars.get(*at) == Some(&'}') {
                        *at += 1;
                        return;
                    }
                    let before = *at;
                    parse_use_tree(chars, at, &path, leaves);
                    skip_space(at);
                    match chars.get(*at) {
                        Some(',') => *at += 1,
                        Some('}') => {
                            *at += 1;
                            return;
                        }
                        _ => return,
                    }
                    if *at == before {
                        return;
                    }
                }
            }
            Some('*') => {
                *at += 1;
                leaves.push((path, "*".to_owned(), *at));
                return;
            }
            Some(&first) if identifier(first) => {
                let start = *at;
                while chars.get(*at).is_some_and(|c| identifier(*c)) {
                    *at += 1;
                }
                let word: String = chars[start..*at].iter().collect();
                skip_space(at);
                if chars.get(*at..*at + 2) == Some(&['a', 's'])
                    && chars.get(*at + 2).is_some_and(|c| c.is_whitespace())
                {
                    *at += 2;
                    skip_space(at);
                    let alias_start = *at;
                    while chars.get(*at).is_some_and(|c| identifier(*c)) {
                        *at += 1;
                    }
                    let alias: String = chars[alias_start..*at].iter().collect();
                    path.push(word);
                    leaves.push((path, alias, *at));
                    return;
                }
                if chars.get(*at..*at + 2) == Some(&[':', ':']) {
                    path.push(word);
                    *at += 2;
                    continue;
                }
                // `a::b::{self}` binds `b` and names the prefix itself.
                let name = if word == "self" {
                    path.last().cloned().unwrap_or(word)
                } else {
                    path.push(word.clone());
                    word
                };
                leaves.push((path, name, *at));
                return;
            }
            _ => {
                if path.len() > prefix.len() {
                    let name = path.last().cloned().unwrap_or_default();
                    leaves.push((path, name, *at));
                }
                return;
            }
        }
    }
}

/// One module of the crate under analysis: where it lives, the paths it names, and the names its
/// `use` declarations bind.
struct SplitModule {
    file: String,
    uses: Vec<NamedPath>,
    inline: Vec<NamedPath>,
    imports: BTreeMap<String, Vec<String>>,
}

/// The module path of a source file below `src` (`crate` for `lib.rs`), `::` separated.
fn module_path_of(relative: &str) -> String {
    let stem = relative.strip_suffix(".rs").unwrap_or(relative);
    let mut segments: Vec<&str> = stem.split('/').collect();
    if matches!(segments.last(), Some(&"mod")) {
        segments.pop();
    }
    if segments == ["lib"] || segments.is_empty() {
        return "crate".to_owned();
    }
    segments.join("::")
}

/// Analyse the sources of one crate, keyed by module path. `sources` maps a path below `src`
/// (`execution/auth.rs`) to its text.
fn analyse_modules(
    sources: &BTreeMap<String, String>,
    inline_roots: &[&str],
) -> BTreeMap<String, SplitModule> {
    sources
        .iter()
        .map(|(relative, source)| {
            let (uses, inline) = named_paths(source, inline_roots);
            let mut imports = BTreeMap::new();
            for leaf in &uses {
                if leaf.name != "*" && leaf.name != "_" {
                    imports
                        .entry(leaf.name.clone())
                        .or_insert_with(|| leaf.segments.clone());
                }
            }
            (
                module_path_of(relative),
                SplitModule {
                    file: relative.clone(),
                    uses,
                    inline,
                    imports,
                },
            )
        })
        .collect()
}

fn child_module(parent: &str, name: &str) -> String {
    if parent == "crate" {
        name.to_owned()
    } else {
        format!("{parent}::{name}")
    }
}

fn parent_module(module: &str) -> Option<String> {
    if module == "crate" {
        return None;
    }
    Some(
        module
            .rsplit_once("::")
            .map_or("crate", |(parent, _)| parent)
            .to_owned(),
    )
}

/// The module that defines what `path` names when written inside `from`: modules are walked, an
/// imported name is followed to its own path, and anything else is an item the current module
/// defines. A path that leaves the crate resolves to `None`.
fn resolve_module(
    modules: &BTreeMap<String, SplitModule>,
    from: &str,
    path: &[String],
    depth: usize,
) -> Option<String> {
    if depth > 8 {
        return None;
    }
    let first = path.first()?;
    let (mut current, mut rest): (String, &[String]) = match first.as_str() {
        "crate" => ("crate".to_owned(), &path[1..]),
        "self" => (from.to_owned(), &path[1..]),
        "super" => {
            let (mut module, mut rest) = (from.to_owned(), path);
            while rest.first().map(String::as_str) == Some("super") {
                module = parent_module(&module)?;
                rest = &rest[1..];
            }
            (module, rest)
        }
        name if modules.contains_key(&child_module(from, name)) => (from.to_owned(), path),
        name => {
            let target = modules.get(from)?.imports.get(name)?;
            let module = resolve_module(modules, from, target, depth + 1)?;
            (module, &path[1..])
        }
    };
    while let Some(segment) = rest.first() {
        let child = child_module(&current, segment);
        if modules.contains_key(&child) {
            current = child;
            rest = &rest[1..];
            continue;
        }
        if let Some(target) = modules
            .get(&current)
            .and_then(|module| module.imports.get(segment))
            && let Some(module) = resolve_module(modules, &current, target, depth + 1)
        {
            return Some(module);
        }
        break;
    }
    Some(current)
}

/// One reference from a contract module into an interpreter module.
#[derive(Clone, Debug, PartialEq, Eq)]
struct SplitReference {
    from_unit: String,
    to_unit: String,
    file: String,
    line: usize,
    path: String,
}

/// The references that contract modules make into interpreter modules, across `use` leaves and
/// inline `crate::`, `super::` and `self::` paths.
fn contract_interpreter_references(
    modules: &BTreeMap<String, SplitModule>,
    lists: SplitLists,
) -> Vec<SplitReference> {
    let mut found = Vec::new();
    for (module, analysed) in modules {
        let Some((SplitSide::Contract, from_unit)) = lists.designation(module) else {
            continue;
        };
        for named in analysed.uses.iter().chain(&analysed.inline) {
            let Some(target) = resolve_module(modules, module, &named.segments, 0) else {
                continue;
            };
            if let Some((SplitSide::Interpreter, to_unit)) = lists.designation(&target) {
                found.push(SplitReference {
                    from_unit: from_unit.to_owned(),
                    to_unit: to_unit.to_owned(),
                    file: analysed.file.clone(),
                    line: named.line,
                    path: named.segments.join("::"),
                });
            }
        }
    }
    found
}

/// The sites per (contract module, interpreter module) pair.
fn references_by_pair(
    references: &[SplitReference],
) -> BTreeMap<(String, String), Vec<&SplitReference>> {
    let mut pairs: BTreeMap<(String, String), Vec<&SplitReference>> = BTreeMap::new();
    for reference in references {
        pairs
            .entry((reference.from_unit.clone(), reference.to_unit.clone()))
            .or_default()
            .push(reference);
    }
    pairs
}

/// Disagreements between the references found and the recorded table: a pair that grew or is new
/// names its sites, a pair that shrank or vanished says which number to lower.
fn split_reference_problems(
    references: &[SplitReference],
    recorded: &[(&str, &str, usize)],
) -> Vec<String> {
    let pairs = references_by_pair(references);
    let recorded: BTreeMap<(String, String), usize> = recorded
        .iter()
        .map(|(from, to, count)| ((from.to_string(), to.to_string()), *count))
        .collect();
    let mut problems = Vec::new();
    for ((from, to), sites) in &pairs {
        let allowed = recorded
            .get(&(from.clone(), to.clone()))
            .copied()
            .unwrap_or(0);
        if sites.len() > allowed {
            let mut listed: Vec<String> = sites
                .iter()
                .map(|site| format!("  {}:{} names {}", site.file, site.line, site.path))
                .collect();
            listed.sort();
            problems.push(format!(
                "{from} -> {to}: {} found, {allowed} recorded. A contract module may not reach the interpreter: \
                 move the item to a contract module, or find the new reference among:\n{}",
                sites.len(),
                listed.join("\n")
            ));
        }
    }
    for ((from, to), allowed) in &recorded {
        let found = pairs
            .get(&(from.clone(), to.clone()))
            .map_or(0, |sites| sites.len());
        if found < *allowed {
            problems.push(format!(
                "{from} -> {to}: {found} found, {allowed} recorded; the references went down, so lower \
                 the number in CONTRACT_TO_INTERPRETER to {found}{}",
                if found == 0 { " (delete the row)" } else { "" }
            ));
        }
    }
    problems
}

/// The sources of `core/core/src` by path below `src`, without test-only files.
fn core_sources(root: &Path) -> BTreeMap<String, String> {
    let src = root.join("core/core/src");
    let mut files = Vec::new();
    source_files(&src, &mut files);
    let test_only = test_only_files(&files);
    files
        .into_iter()
        .filter(|file| !test_only.contains(file))
        .map(|file| {
            (
                relative_path(&src, &file),
                fs::read_to_string(&file).unwrap(),
            )
        })
        .collect()
}

#[test]
fn contract_files_reach_the_interpreter_only_at_recorded_sites() {
    let root = workspace_root();
    let sources = core_sources(&root);
    assert!(!sources.is_empty(), "core sources not found");
    let modules = analyse_modules(&sources, &["crate", "super", "self"]);
    let paths: BTreeSet<String> = modules.keys().cloned().collect();
    let undesignated = SPLIT_LISTS.undesignated(&paths);
    assert!(
        undesignated.is_empty(),
        "core split lists:\n{}",
        undesignated.join("\n")
    );
    let references = contract_interpreter_references(&modules, SPLIT_LISTS);
    let problems = split_reference_problems(&references, CONTRACT_TO_INTERPRETER);
    assert!(
        problems.is_empty(),
        "contract files reach into the interpreter (see the core split notes in docs/architecture/):\n{}",
        problems.join("\n")
    );
}

/// The `clyote_core::<module or item>` paths the production code of `files` names, each with the
/// `file:line` sites. `files` pairs a display path with its text.
fn core_items_named(files: &[(String, String)]) -> BTreeMap<String, Vec<String>> {
    let mut items: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (file, source) in files {
        let (uses, inline) = named_paths(source, &["clyote_core"]);
        for named in uses.iter().chain(&inline) {
            if named.segments.first().map(String::as_str) == Some("clyote_core")
                && let Some(second) = named.segments.get(1)
            {
                items
                    .entry(format!("clyote_core::{second}"))
                    .or_default()
                    .push(format!("{file}:{}", named.line));
            }
        }
    }
    items
}

/// A new item names its sites; an item nobody names any more asks for its row to go.
fn core_item_problems(found: &BTreeMap<String, Vec<String>>, recorded: &[&str]) -> Vec<String> {
    let mut problems = Vec::new();
    for (item, sites) in found {
        if !recorded.contains(&item.as_str()) {
            problems.push(format!(
                "{item} is new in the crates the Clyote Transform binary links; they may only name what \
                 CLYOTE_TRANSFORM_CHAIN_CORE_ITEMS records. Named at:\n{}",
                sites
                    .iter()
                    .map(|site| format!("  {site}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            ));
        }
    }
    for item in recorded {
        if !found.contains_key(*item) {
            problems.push(format!(
                "{item} is recorded but no transform-chain crate names it any more; remove it from CLYOTE_TRANSFORM_CHAIN_CORE_ITEMS"
            ));
        }
    }
    problems
}

#[test]
fn transform_chain_names_only_recorded_core_modules() {
    let root = workspace_root();
    let mut files = Vec::new();
    for member in CLYOTE_TRANSFORM_CHAIN_CRATES {
        let src = root.join(member).join("src");
        assert!(src.is_dir(), "{member}/src not found");
        source_files(&src, &mut files);
    }
    let test_only = test_only_files(&files);
    let sources: Vec<(String, String)> = files
        .iter()
        .filter(|file| !test_only.contains(*file))
        .map(|file| {
            (
                relative_path(&root, file),
                fs::read_to_string(file).unwrap(),
            )
        })
        .collect();
    let problems = core_item_problems(
        &core_items_named(&sources),
        CLYOTE_TRANSFORM_CHAIN_CORE_ITEMS,
    );
    assert!(
        problems.is_empty(),
        "the crates the Clyote Transform binary links name a new clyote-core module (see the core split notes in docs/architecture/):\n{}",
        problems.join("\n")
    );
}

fn synthetic_sources(files: &[(&str, &str)]) -> BTreeMap<String, String> {
    files
        .iter()
        .map(|(path, text)| (path.to_string(), text.to_string()))
        .collect()
}

fn synthetic_lists() -> SplitLists<'static> {
    SplitLists {
        contract: &["engine", "engine::ports"],
        interpreter: &["engine::compile", "interp", "load"],
        facades: &["crate"],
    }
}

#[test]
fn split_scanner_counts_each_contract_reference_into_the_interpreter() {
    let sources = synthetic_sources(&[
        (
            "lib.rs",
            "pub use interp::Thing;\npub mod engine;\npub mod interp;\npub mod load;\n",
        ),
        (
            "engine.rs",
            "use crate::interp::{Other, helper as aid};\nuse crate::Thing;\nuse crate::load::*;\n\
             use std::fmt;\nfn run() { crate::interp::go(); }\n// crate::interp::in_a_comment\n\
             const TEXT: &str = \"crate::interp::in_a_string\";\n\
             #[cfg(test)]\nmod tests {\n    use crate::interp::only_in_tests;\n}\n",
        ),
        (
            "engine/ports.rs",
            "use super::compile::Plan;\nuse super::super::interp::Deep;\n",
        ),
        ("engine/compile.rs", "use crate::interp::Fine;\n"),
        ("interp.rs", "use crate::engine::Fine;\n"),
        ("load.rs", "pub fn go() {}\n"),
    ]);
    let modules = analyse_modules(&sources, &["crate", "super", "self"]);
    let references = contract_interpreter_references(&modules, synthetic_lists());
    let found: Vec<(&str, &str, &str, usize)> = references
        .iter()
        .map(|r| {
            (
                r.from_unit.as_str(),
                r.to_unit.as_str(),
                r.file.as_str(),
                r.line,
            )
        })
        .collect();
    assert_eq!(
        found,
        vec![
            ("engine", "interp", "engine.rs", 1),
            ("engine", "interp", "engine.rs", 1),
            ("engine", "interp", "engine.rs", 2),
            ("engine", "load", "engine.rs", 3),
            ("engine", "interp", "engine.rs", 5),
            ("engine::ports", "engine::compile", "engine/ports.rs", 1),
            ("engine::ports", "interp", "engine/ports.rs", 2),
        ],
        "one site per use leaf and inline path; the interpreter's own references, comments, strings \
         and test modules do not count; a re-export of the facade resolves to the defining module"
    );
}

#[test]
fn split_ratchet_fails_on_a_new_reference_and_asks_to_lower_a_dropped_one() {
    let sources = synthetic_sources(&[
        ("lib.rs", "pub mod engine;\npub mod interp;\n"),
        (
            "engine.rs",
            "use crate::interp::Other;\nuse crate::interp::More;\n",
        ),
        ("interp.rs", "pub struct Other;\npub struct More;\n"),
    ]);
    let modules = analyse_modules(&sources, &["crate", "super", "self"]);
    let references = contract_interpreter_references(&modules, synthetic_lists());
    let new_pair = split_reference_problems(&references, &[]);
    assert_eq!(new_pair.len(), 1);
    assert!(
        new_pair[0].contains("engine -> interp: 2 found, 0 recorded")
            && new_pair[0].contains("engine.rs:1")
            && new_pair[0].contains("engine.rs:2"),
        "{new_pair:?}"
    );
    let grown = split_reference_problems(&references, &[("engine", "interp", 1)]);
    assert!(grown[0].contains("2 found, 1 recorded"), "{grown:?}");
    assert!(split_reference_problems(&references, &[("engine", "interp", 2)]).is_empty());
    let dropped = split_reference_problems(&references, &[("engine", "interp", 3)]);
    assert!(
        dropped[0].contains("lower the number in CONTRACT_TO_INTERPRETER to 2"),
        "{dropped:?}"
    );
    let gone = split_reference_problems(&[], &[("engine", "interp", 1)]);
    assert!(gone[0].contains("(delete the row)"), "{gone:?}");
}

#[test]
fn split_lists_pick_the_longest_entry_and_report_modules_on_no_side() {
    let lists = synthetic_lists();
    assert_eq!(
        lists.designation("engine::ports::sink"),
        Some((SplitSide::Contract, "engine::ports"))
    );
    assert_eq!(
        lists.designation("engine::compile::extra"),
        Some((SplitSide::Interpreter, "engine::compile"))
    );
    assert_eq!(
        lists.designation("engine::other"),
        Some((SplitSide::Contract, "engine"))
    );
    assert_eq!(lists.designation("enginex"), None, "a prefix ends at `::`");
    let modules: BTreeSet<String> = ["crate", "engine", "engine::compile", "enginex"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let problems = lists.undesignated(&modules);
    assert!(
        problems
            .iter()
            .any(|p| p.contains("`enginex` is on no side"))
    );
    assert!(
        problems
            .iter()
            .any(|p| p.contains("`engine::ports` names no module"))
    );
    assert!(
        problems
            .iter()
            .any(|p| p.contains("`interp` names no module"))
    );
}

#[test]
fn use_trees_expand_groups_aliases_self_and_globs() {
    let (uses, inline) = named_paths(
        "pub(crate) use a::b::{\n    c,\n    d::{e as f, self},\n    g::*,\n};\nuse ::std::fmt;\nlet x = crate::m::T::<u8>::new(1);\n",
        &["crate"],
    );
    let leaves: Vec<(String, String, usize)> = uses
        .iter()
        .map(|named| (named.segments.join("::"), named.name.clone(), named.line))
        .collect();
    assert_eq!(
        leaves,
        vec![
            ("a::b::c".to_owned(), "c".to_owned(), 2),
            ("a::b::d::e".to_owned(), "f".to_owned(), 3),
            ("a::b::d".to_owned(), "d".to_owned(), 3),
            ("a::b::g".to_owned(), "*".to_owned(), 4),
        ],
        "each leaf keeps its own line"
    );
    assert_eq!(inline.len(), 1);
    assert_eq!(inline[0].segments.join("::"), "crate::m::T");
    assert_eq!(inline[0].line, 7);
}

#[test]
fn transform_chain_item_ratchet_fails_on_a_new_module_and_on_a_stale_row() {
    let files = vec![(
        "cli/transform/src/main.rs".to_owned(),
        "use clyote_core::{commit::Pointer, execution::Limits};\nfn f() { clyote_core::mapping::map(); }\n\
         #[cfg(test)]\nmod tests { use clyote_core::secrets::X; }\n"
            .to_owned(),
    )];
    let found = core_items_named(&files);
    assert_eq!(
        found.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![
            "clyote_core::commit",
            "clyote_core::execution",
            "clyote_core::mapping"
        ]
    );
    assert!(
        core_item_problems(
            &found,
            &[
                "clyote_core::commit",
                "clyote_core::execution",
                "clyote_core::mapping"
            ]
        )
        .is_empty()
    );
    let new = core_item_problems(&found, &["clyote_core::commit", "clyote_core::execution"]);
    assert_eq!(new.len(), 1);
    assert!(
        new[0].contains("clyote_core::mapping is new")
            && new[0].contains("cli/transform/src/main.rs:2"),
        "{new:?}"
    );
    let stale = core_item_problems(
        &found,
        &[
            "clyote_core::commit",
            "clyote_core::execution",
            "clyote_core::mapping",
            "clyote_core::gone",
        ],
    );
    assert!(
        stale[0].contains("clyote_core::gone is recorded"),
        "{stale:?}"
    );
}

#[test]
fn neutral_scan_errors_on_a_member_without_sources_and_tolerates_a_planned_crate() {
    let root = Path::new("/ws");
    let members = vec![
        ("clyote-core".to_owned(), root.join("core/core")),
        ("hollow".to_owned(), root.join("core/hollow")),
    ];
    let planned = [("clyote-contract", "core/contract")];
    let exists = |path: &Path| path == root.join("core/core/src");
    let dirs = neutral_source_dirs(
        root,
        &members,
        &["clyote-core", "clyote-contract"],
        &planned,
        &exists,
    );
    assert_eq!(
        dirs,
        Ok(vec![root.join("core/core/src")]),
        "a planned crate with no directory is skipped"
    );
    let created = |path: &Path| path == root.join("core/contract/src");
    assert_eq!(
        neutral_source_dirs(root, &[], &["clyote-contract"], &planned, &created),
        Ok(vec![root.join("core/contract/src")]),
        "the planned directory is scanned as soon as it exists"
    );
    let problems = neutral_source_dirs(root, &members, &["hollow"], &planned, &exists).unwrap_err();
    assert!(
        problems[0].contains("`hollow` is a workspace member")
            && problems[0].contains("core/hollow/src"),
        "{problems:?}"
    );
    let unknown = neutral_source_dirs(root, &members, &["mystery"], &planned, &exists).unwrap_err();
    assert!(
        unknown[0].contains("neither a workspace member nor in PLANNED_NEUTRAL_CRATES"),
        "{unknown:?}"
    );
}

/// A Pipeline over a manifest that exists is written offline. `pipeline/create/guided.rs` and
/// `pipeline/probe.rs` are what reads an API: they run only when a manifest is written first, from
/// `--from-openapi` or `--url`, and are left out of this list for that reason.
#[test]
fn pipeline_create_has_no_socket_client_or_secret_resolution_path() {
    let root = workspace_root();
    for file in [
        "cli/extract/src/commands/pipeline.rs",
        "cli/extract/src/commands/pipeline/create.rs",
        "cli/extract/src/commands/pipeline/list.rs",
        "cli/extract/src/commands/pipeline/selection.rs",
        "cli/extract/src/commands/pipeline/install.rs",
        "cli/extract/src/commands/pipeline/interactive.rs",
    ] {
        let source = fs::read_to_string(root.join(file)).unwrap();
        for forbidden in [
            "reqwest",
            "clyote_http",
            "clyote_gcs",
            "HttpPort",
            "SecretPort",
            "source_client",
            "discover_catalog",
            "with_ports",
            "with_http_components",
            "TcpStream",
            "TcpListener",
            "UdpSocket",
            "std::net",
            "std::process::Command",
            "composition::secrets",
            "std::env::var",
        ] {
            assert!(
                !source.contains(forbidden),
                "{file} must remain offline: {forbidden}"
            );
        }
    }
}

/// The crates that write rows, files or tables for a destination, or read what they wrote. Each
/// takes the names of the output contract's columns from `clyote_core::output_contract` and never
/// spells one itself, so a column renamed or added is one change in the core.
const CONTRACT_NAME_CRATES: &[&str] = &[
    "adapters/clickhouse",
    "adapters/databricks",
    "adapters/duckdb",
    "adapters/iceberg",
    "adapters/kafka",
    "adapters/local",
    "adapters/mssql",
    "adapters/mysql",
    "adapters/postgres",
    "adapters/redshift",
    "adapters/clyote-view",
    "adapters/snowflake",
    "core/formats",
    "providers/aws/s3",
    "providers/azure/blob",
    "providers/gcp/bigquery",
    "providers/gcp/gcs",
];

/// Every column name the output contract defines or retired, which no destination crate may spell
/// in production code.
fn contract_names() -> Vec<&'static str> {
    use clyote_core::output_contract as contract;
    let mut names = vec![
        contract::PAYLOAD_COLUMN,
        contract::FILES_COLUMN,
        contract::RETIRED_ORDINAL_COLUMN,
        contract::RETIRED_PAYLOAD_COLUMN,
        "_clyote_payload",
    ];
    names.extend(contract::CONTROL_COLUMNS.iter().map(|column| column.name));
    names.extend(contract::FILE_LANDING_COLUMNS);
    names
}

/// The contract column names a production line spells, as a whole identifier. A comment line spells
/// nothing.
fn contract_name_hits(line: &str, names: &[&'static str]) -> Vec<&'static str> {
    if line.trim_start().starts_with("//") {
        return Vec::new();
    }
    let identifier = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    let bytes = line.as_bytes();
    names
        .iter()
        .copied()
        .filter(|name| {
            line.match_indices(name).any(|(at, _)| {
                (at == 0 || !identifier(bytes[at - 1]))
                    && bytes
                        .get(at + name.len())
                        .is_none_or(|byte| !identifier(*byte))
            })
        })
        .collect()
}

#[test]
fn destination_crates_spell_no_contract_column_name() {
    let root = workspace_root();
    let names = contract_names();
    let mut found = Vec::new();
    for member in CONTRACT_NAME_CRATES {
        let mut files = Vec::new();
        source_files(&root.join(member).join("src"), &mut files);
        for file in files {
            let source = fs::read_to_string(&file).unwrap();
            for line in non_test_source(&source) {
                for hit in contract_name_hits(line, &names) {
                    found.push(format!(
                        "{} spells {hit}",
                        file.strip_prefix(&root).unwrap().display()
                    ));
                }
            }
        }
    }
    assert!(
        found.is_empty(),
        "take the name from clyote_core::output_contract instead:\n{}",
        found.join("\n")
    );
}

#[test]
fn contract_name_scanner_flags_a_whole_name_in_code_not_in_a_comment() {
    let names = contract_names();
    assert_eq!(
        contract_name_hits("let c = \"_clyote_record_json\";", &names),
        vec!["_clyote_record_json"]
    );
    assert_eq!(
        contract_name_hits("SELECT x AS \"_clyote_raw_id\"", &names),
        vec!["_clyote_raw_id"]
    );
    assert!(contract_name_hits("// _clyote_record_json holds the record", &names).is_empty());
    // A longer identifier that contains a name is another name.
    assert!(contract_name_hits("let c = \"_clyote_record_json_copy\";", &names).is_empty());
    assert!(contract_name_hits("let c = \"my_clyote_raw_id\";", &names).is_empty());
}

/// The destination types the binary registers, as the names `main.rs` gives to the registry: the
/// first argument of the runtime registration and the declarations for unavailable types.
fn registered_destination_types() -> BTreeSet<String> {
    let source = fs::read_to_string(workspace_root().join("core/destinations/src/lib.rs")).unwrap();
    let mut found = BTreeSet::new();
    for call in [
        "register_runtime(",
        "register_unavailable(",
        "register_not_compiled(",
        "register_uncompiled_destination(",
    ] {
        for (at, _) in source.match_indices(call) {
            let rest = source[at + call.len()..].trim_start();
            if let Some(rest) = rest.strip_prefix('"')
                && let Some(end) = rest.find('"')
            {
                found.insert(rest[..end].to_owned());
            }
        }
    }
    found
}

/// Where the conformance test of a destination type lives: the tests directory that holds a test
/// named `conforms_to_output_contract`, which must call `conformance::verify`. The object
/// destinations write through the shared Parquet and Avro sink, so one test over that sink serves
/// them, and each of them must use the sink.
const CONFORMANCE_HOMES: &[(&str, &str, &str)] = &[
    ("azure_blob", "core/formats", "providers/azure/blob"),
    ("bigquery", "providers/gcp/bigquery", ""),
    ("clickhouse", "adapters/clickhouse", ""),
    ("databricks", "adapters/databricks", ""),
    ("devnull", "core/destinations", ""),
    ("duckdb", "adapters/duckdb", ""),
    ("gcs", "core/formats", "providers/gcp/gcs"),
    ("kafka", "adapters/kafka", ""),
    ("local", "core/formats", "cli/extract"),
    ("mssql", "adapters/mssql", ""),
    ("mysql", "adapters/mysql", ""),
    ("postgres", "adapters/postgres", ""),
    ("pubsub", "providers/gcp/pubsub", ""),
    ("redshift", "adapters/redshift", ""),
    ("s3", "core/formats", "providers/aws/s3"),
    ("sheets", "adapters/sheets", ""),
    ("snowflake", "adapters/snowflake", ""),
];

/// The destination types that do not deliver the contract yet, each with the reason. Every other
/// registered destination type has a conformance test, which the test below requires; a type is on
/// this list or has that test, never both and never neither. Removing a type from the list means
/// writing its test.
const EXEMPT_DESTINATIONS: [(&str, &str); 0] = [];

/// The reason a destination type is exempt from the contract, or `None` when it must conform.
fn exemption(destination_type: &str) -> Option<&'static str> {
    EXEMPT_DESTINATIONS
        .iter()
        .find(|(name, _)| *name == destination_type)
        .map(|(_, reason)| *reason)
}

/// Whether the tests of a destination crate hold its conformance test, and every test of that name
/// calls `conformance::verify`, which judges the rows the destination wrote. The name alone does not
/// count: a test that only encodes a row proves nothing about what the runtime emits.
fn has_conformance_test(crate_dir: &str) -> bool {
    let mut files = Vec::new();
    source_files(&workspace_root().join(crate_dir).join("tests"), &mut files);
    let mut found = false;
    for file in &files {
        for body in conformance_test_bodies(&fs::read_to_string(file).unwrap()) {
            if !body.contains("conformance::verify(") {
                return false;
            }
            found = true;
        }
    }
    found
}

/// The text of every function whose name ends in `conforms_to_output_contract`, from its signature
/// to the closing brace at the same indentation. A test function that is not nested in a module
/// ends at a brace in column 0, which rustfmt keeps.
fn conformance_test_bodies(text: &str) -> Vec<String> {
    let mut bodies = Vec::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        let trimmed = line.trim_start();
        if !(trimmed.starts_with("fn ") && trimmed.contains("conforms_to_output_contract()")) {
            continue;
        }
        let closing = format!("{}}}", &line[..line.len() - trimmed.len()]);
        let mut body = format!("{line}\n");
        for next in lines.by_ref() {
            body.push_str(next);
            body.push('\n');
            if next == closing {
                break;
            }
        }
        bodies.push(body);
    }
    bodies
}

#[test]
fn the_conformance_test_body_is_read_from_its_own_signature_to_its_closing_brace() {
    let judged = "#[test]\nfn conforms_to_output_contract() {\n    conformance::verify(&facts, &rows).unwrap();\n}\n";
    let bodies = conformance_test_bodies(judged);
    assert_eq!(bodies.len(), 1);
    assert!(bodies[0].contains("conformance::verify("));

    // A test that only has the name, and a call in another function, does not count.
    let named = "#[test]\nfn conforms_to_output_contract() {\n    assert!(true);\n}\n\nfn other() {\n    conformance::verify(&a, &b);\n}\n";
    let bodies = conformance_test_bodies(named);
    assert_eq!(bodies.len(), 1);
    assert!(!bodies[0].contains("conformance::verify("));

    // A test nested in a module ends at the brace of its own indentation.
    let nested = "mod unit {\n    #[test]\n    fn parquet_conforms_to_output_contract() {\n        conformance::verify(&facts, &rows).unwrap();\n    }\n    fn other() {}\n}\n";
    let bodies = conformance_test_bodies(nested);
    assert_eq!(bodies.len(), 1);
    assert!(bodies[0].contains("conformance::verify("));
    assert!(!bodies[0].contains("other"));
}

#[test]
fn every_registered_destination_type_conforms_to_the_output_contract_or_is_exempt() {
    let registered = registered_destination_types();
    assert!(
        registered.len() >= 10,
        "the scan of the destinations crate found only {registered:?}"
    );
    let mut problems = Vec::new();
    for destination_type in &registered {
        let exemption = exemption(destination_type);
        let home = CONFORMANCE_HOMES
            .iter()
            .find(|(name, _, _)| name == destination_type);
        match (exemption, home) {
            (Some(reason), None) if reason.trim().len() >= 20 => {}
            (Some(_), None) => problems.push(format!("{destination_type}: the reason is empty")),
            (Some(_), Some(_)) => problems.push(format!(
                "{destination_type}: exempt and also has a conformance test; remove the exemption"
            )),
            (None, None) => problems.push(format!(
                "{destination_type}: no conformance test and no exemption"
            )),
            (None, Some((_, tests, writer))) => {
                if !has_conformance_test(tests) {
                    problems.push(format!(
                        "{destination_type}: {tests}/tests has no conforms_to_output_contract test that calls conformance::verify"
                    ));
                }
                if !writer.is_empty() {
                    let manifest =
                        fs::read_to_string(workspace_root().join(writer).join("Cargo.toml"))
                            .unwrap();
                    if !manifest.contains("clyote-formats") {
                        problems.push(format!(
                            "{destination_type}: {writer} does not write through the shared sink"
                        ));
                    }
                }
            }
        }
    }
    for (name, _) in EXEMPT_DESTINATIONS {
        if !registered.contains(name) {
            problems.push(format!(
                "{name}: exempt but not a registered destination type"
            ));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// The destination types that derive the control values of every row and discard the row. They
/// have a conformance test, and their `control_columns` capability is false because no row carries
/// the columns anywhere.
const DISCARDING_DESTINATIONS: [&str; 1] = ["devnull"];

/// The `control_columns` capability of a native run says whether each row carries the `_clyote_*`
/// control columns. A destination type with a conformance test writes them, so the flag must say
/// so, and the flag may be false only for a type that discards its rows.
#[test]
fn the_control_columns_capability_agrees_with_the_conformance_registration() {
    use clyote_core::destinations::{DestinationOperation, capabilities};
    // Registering twice is refused; a registry another test filled is as good.
    let _ = clyote_destinations::register();
    let mut checked = 0;
    let mut problems = Vec::new();
    for (destination_type, _, _) in CONFORMANCE_HOMES {
        // A type this build does not compile has no declaration to read.
        let Some(declared) = capabilities(destination_type, DestinationOperation::NativeRun) else {
            continue;
        };
        checked += 1;
        let writes_columns = !DISCARDING_DESTINATIONS.contains(destination_type);
        if declared.control_columns != writes_columns {
            problems.push(format!(
                "{destination_type}: control_columns is {} but its conformance test says it {}",
                declared.control_columns,
                if writes_columns {
                    "writes the columns"
                } else {
                    "discards its rows"
                }
            ));
        }
    }
    assert!(checked > 0, "no registered destination type is compiled");
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

// ---------------------------------------------------------------------------------------------
// Companion store boundary guard.
//
// Clyote Transform and Clyote Enrich read and write only through Clyote. They may depend on `clyote-core`, on
// `clyote-runtime`, on the crate of their own family and on the adapter crates through their
// registration function alone; they may not name a provider or a store type. Where the code
// still does, the violation is recorded below, counted, with the unit that removes it. Both lists
// are ratchets: a new violation fails the test, and so does an entry that no longer matches, so a
// list can only shrink.
// ---------------------------------------------------------------------------------------------

/// The crates of the two companions: the two binaries and the two libraries.
const COMPANION_CRATES: &[&str] = &[
    "clyote-transform-cli",
    "clyote-enrich-cli",
    "clyote-transform",
    "clyote-enrich-engine",
];

/// The library each companion binary is built on. A companion library depends on no workspace crate.
const COMPANION_FAMILY: &[(&str, &str)] = &[
    ("clyote-transform-cli", "clyote-transform"),
    ("clyote-enrich-cli", "clyote-enrich-engine"),
];

/// The adapter crates a companion may depend on, to call their `register` function and nothing else.
const REGISTRATION_ONLY: &[&str] = &[
    "clyote-azure-blob",
    "clyote-bigquery",
    "clyote-databricks",
    "clyote-destinations",
    "clyote-duckdb",
    "clyote-files",
    "clyote-gcs",
    "clyote-iceberg",
    "clyote-local",
    "clyote-mssql",
    "clyote-mysql",
    "clyote-postgres",
    "clyote-s3",
    "clyote-view",
];

/// The crates whose items a companion may not name, as Rust paths: the adapters (other than their
/// `register` function), the storage clients and the transport and format crates under them.
const COMPANION_PROVIDER_PATHS: &[&str] = &[
    "clyote_azure_blob",
    "clyote_azure_blob_client",
    "clyote_bigquery",
    "clyote_databricks",
    "clyote_destinations",
    "clyote_duckdb",
    "clyote_files",
    "clyote_formats",
    "clyote_gcp_auth",
    "clyote_gcs",
    "clyote_gcs_client",
    "clyote_http",
    "clyote_iceberg",
    "clyote_local",
    "clyote_mssql",
    "clyote_mysql",
    "clyote_object_store",
    "clyote_postgres",
    "clyote_pubsub",
    "clyote_s3",
    "clyote_s3_client",
    "clyote_secret_manager",
    "clyote_view",
];

/// Items of the runtime library that are object-store paths, which companions should stop using directly.
const COMPANION_STORE_ITEMS: &[&str] = &[
    "ProcessStore",
    "clyote_runtime::object",
    "clyote_runtime::process_store",
];

/// Workspace dependencies of a companion crate outside the boundary: `(crate, dependency, reason)`.
/// The third field is why the entry still exists or `permanent:` and the reason.
const COMPANION_DEPENDENCY_RATCHET: &[(&str, &str, &str)] = &[
    (
        "clyote-enrich-cli",
        "clyote-formats",
        "pending: route format writes through runtime",
    ),
    (
        "clyote-enrich-cli",
        "clyote-gcp-auth",
        "permanent: the Vertex client of Clyote Enrich",
    ),
    (
        "clyote-enrich-cli",
        "clyote-gcs-client",
        "permanent: the batch job files are GCS objects Vertex reads",
    ),
    (
        "clyote-enrich-cli",
        "clyote-http",
        "permanent: the Vertex client of Clyote Enrich",
    ),
    (
        "clyote-transform-cli",
        "clyote-formats",
        "pending: route format writes through runtime",
    ),
];

/// Names of a provider or a store in a companion's source: `(file, name, count, reason)`.
const COMPANION_SOURCE_RATCHET: &[(&str, &str, usize, &str)] = &[
    (
        "cli/enrich/src/batch/blobs.rs",
        "clyote_gcs_client",
        1,
        "permanent: the batch job files are GCS objects Vertex reads",
    ),
    (
        "cli/enrich/src/chat.rs",
        "clyote_http",
        1,
        "permanent: the chat-completions client of clyote enrich",
    ),
    (
        "cli/enrich/src/documents.rs",
        "clyote_gcs",
        1,
        "pending: route document stores through runtime",
    ),
    (
        "cli/enrich/src/documents.rs",
        "clyote_local",
        1,
        "pending: route document stores through runtime",
    ),
    (
        "cli/enrich/src/enrich.rs",
        "clyote_formats",
        1,
        "pending: route format writes through runtime",
    ),
    (
        "cli/enrich/src/ledger.rs",
        "clyote_destinations",
        1,
        "permanent: a token ledger in a bucket takes the account settings a Pipeline bundle address takes",
    ),
    (
        "cli/enrich/src/models.rs",
        "clyote_gcp_auth",
        3,
        "permanent: the Vertex client of Clyote Enrich",
    ),
    (
        "cli/enrich/src/output.rs",
        "clyote_formats",
        1,
        "pending: route format writes through runtime",
    ),
    (
        "cli/enrich/src/output.rs",
        "clyote_runtime::object",
        1,
        "pending: route object writes through runtime",
    ),
    (
        "cli/enrich/src/plan.rs",
        "clyote_files",
        1,
        "pending: route file reads through runtime",
    ),
    (
        "cli/enrich/src/run.rs",
        "clyote_files",
        1,
        "pending: route file reads through runtime",
    ),
    (
        "cli/enrich/src/run.rs",
        "clyote_iceberg",
        1,
        "pending: route Iceberg publication through runtime",
    ),
    (
        "cli/enrich/src/taxonomy/candidates.rs",
        "clyote_files",
        1,
        "pending: route file reads through runtime",
    ),
    (
        "cli/enrich/src/types.rs",
        "clyote_files",
        2,
        "pending: route file reads through runtime",
    ),
    (
        "cli/enrich/src/types.rs",
        "clyote_formats",
        1,
        "pending: route format writes through runtime",
    ),
    (
        "cli/enrich/src/vertex.rs",
        "clyote_gcp_auth",
        2,
        "permanent: the Vertex client of Clyote Enrich",
    ),
    (
        "cli/enrich/src/vertex.rs",
        "clyote_http",
        1,
        "permanent: the Vertex client of Clyote Enrich",
    ),
    (
        "cli/enrich/src/vertex/batch.rs",
        "clyote_gcp_auth",
        1,
        "permanent: the Vertex client of Clyote Enrich",
    ),
    (
        "cli/transform/src/command.rs",
        "clyote_iceberg",
        1,
        "pending: route Iceberg publication through runtime",
    ),
    (
        "cli/transform/src/transform/run.rs",
        "clyote_files",
        1,
        "pending: route file reads through runtime",
    ),
    (
        "cli/transform/src/validate.rs",
        "clyote_files",
        2,
        "pending: route file reads through runtime",
    ),
    (
        "cli/transform/src/validate.rs",
        "clyote_formats",
        2,
        "pending: route format writes through runtime",
    ),
    (
        "cli/transform/src/validate.rs",
        "clyote_view",
        1,
        "pending: route view reads through runtime",
    ),
];

fn companion_dependency_violations(members: &[Member]) -> BTreeSet<(String, String)> {
    let workspace: BTreeSet<&str> = members.iter().map(|member| member.name.as_str()).collect();
    let mut found = BTreeSet::new();
    for member in members
        .iter()
        .filter(|m| COMPANION_CRATES.contains(&m.name.as_str()))
    {
        let family = COMPANION_FAMILY
            .iter()
            .find(|(binary, _)| *binary == member.name)
            .map(|(_, library)| *library);
        for dependency in member
            .dependencies
            .iter()
            .filter(|d| workspace.contains(d.as_str()))
        {
            let allowed = dependency == CORE
                || dependency == RUNTIME
                || Some(dependency.as_str()) == family
                || REGISTRATION_ONLY.contains(&dependency.as_str());
            if !allowed {
                found.insert((member.name.clone(), dependency.clone()));
            }
        }
    }
    found
}

/// The provider and store names on one line of a companion's source. A path into an adapter crate
/// is a hit unless it is the crate's `register` function.
fn companion_boundary_hits(line: &str) -> Vec<&'static str> {
    let code = code_only(line);
    let mut hits = Vec::new();
    for name in COMPANION_PROVIDER_PATHS {
        let needle = format!("{name}::");
        let mut from = 0;
        while let Some(at) = code[from..].find(&needle) {
            let start = from + at;
            let after = start + needle.len();
            let boundary = code[..start]
                .chars()
                .next_back()
                .is_none_or(|c| !(c.is_alphanumeric() || c == '_'));
            if boundary && !code[after..].starts_with("register") {
                hits.push(*name);
            }
            from = after;
        }
    }
    for item in COMPANION_STORE_ITEMS {
        let mut from = 0;
        while let Some(at) = code[from..].find(item) {
            let start = from + at;
            let end = start + item.len();
            let before = code[..start].chars().next_back();
            let after = code[end..].chars().next();
            let whole = before.is_none_or(|c| !(c.is_alphanumeric() || c == '_'))
                && after.is_none_or(|c| !(c.is_alphanumeric() || c == '_'));
            if whole {
                hits.push(*item);
            }
            from = end;
        }
    }
    hits
}

fn companion_source_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for crate_dir in [
        "cli/transform",
        "engine/transform",
        "cli/enrich",
        "engine/enrich",
    ] {
        source_files(&root.join(crate_dir).join("src"), &mut files);
    }
    files
}

#[test]
fn companions_depend_only_on_the_core_the_runtime_their_family_and_registrations() {
    let found = companion_dependency_violations(&members());
    let recorded: BTreeSet<(String, String)> = COMPANION_DEPENDENCY_RATCHET
        .iter()
        .map(|(from, to, _)| ((*from).to_owned(), (*to).to_owned()))
        .collect();
    let new: Vec<_> = found.difference(&recorded).collect();
    let stale: Vec<_> = recorded.difference(&found).collect();
    assert!(
        new.is_empty() && stale.is_empty(),
        "companion dependencies outside the boundary of K4. New (remove them): {new:?}. Recorded but gone (remove the entry): {stale:?}"
    );
}

#[test]
fn companion_sources_name_no_provider_or_store_type_beyond_the_recorded_sites() {
    let root = workspace_root();
    let files = companion_source_files(&root);
    assert!(!files.is_empty(), "companion sources not found");
    let measured = count_hits(&root, &files, companion_boundary_hits);
    assert_ratchet(
        "a companion names a provider or a store type; go through the runtime registry, or record the count with its unit",
        &measured,
        &ratchet_records(
            COMPANION_SOURCE_RATCHET
                .iter()
                .map(|(file, name, count, unit)| (format!("{file} ({name})"), *count, *unit)),
        ),
    );
}

#[test]
fn the_companion_boundary_scanner_flags_a_planted_provider_path_and_spares_registration() {
    assert_eq!(
        companion_boundary_hits("let store = clyote_gcs::GcsStore::new();"),
        vec!["clyote_gcs"]
    );
    assert_eq!(
        companion_boundary_hits("use clyote_local::{LocalStore, register_local};"),
        vec!["clyote_local"]
    );
    assert!(companion_boundary_hits("clyote_gcs::register_gcs()?;").is_empty());
    assert!(companion_boundary_hits("// clyote_gcs::GcsStore in a comment").is_empty());
    assert!(companion_boundary_hits("let name = \"clyote_gcs::GcsStore\";").is_empty());
    assert_eq!(
        companion_boundary_hits("enum ProcessStore {}"),
        vec!["ProcessStore"]
    );
    assert!(companion_boundary_hits("struct ProcessStores;").is_empty());
    assert!(companion_boundary_hits("my_clyote_gcs::X").is_empty());
}

#[test]
fn the_companion_dependency_rule_bites_on_a_new_adapter_client_and_spares_the_boundary() {
    let clyote_transform_cli = "[package]\nname = \"clyote-transform-cli\"\n[dependencies]\nclyote-core = { path = \"x\" }\nclyote-runtime = { path = \"x\" }\nclyote-transform = { path = \"x\" }\nclyote-gcs = { path = \"x\" }\nclyote-s3-client = { path = \"x\" }\n";
    let members = vec![
        fixture_member("clyote-transform-cli", clyote_transform_cli),
        fixture_member("clyote-core", "[package]\nname = \"clyote-core\"\n"),
        fixture_member("clyote-runtime", "[package]\nname = \"clyote-runtime\"\n"),
        fixture_member(
            "clyote-transform",
            "[package]\nname = \"clyote-transform\"\n",
        ),
        fixture_member("clyote-gcs", "[package]\nname = \"clyote-gcs\"\n"),
        fixture_member(
            "clyote-s3-client",
            "[package]\nname = \"clyote-s3-client\"\n",
        ),
    ];
    assert_eq!(
        companion_dependency_violations(&members),
        BTreeSet::from([(
            "clyote-transform-cli".to_owned(),
            "clyote-s3-client".to_owned()
        )])
    );
}

/// A reader that closes the pipe (`| head`) is not a failure, and `println!` panics on it: what a
/// command writes to standard output goes through `outln!`, `out!` or `print_line` of the runtime.
#[test]
fn no_command_writes_to_standard_output_with_println() {
    let root = workspace_root();
    let mut files = Vec::new();
    source_files(&root.join("core/runtime/src"), &mut files);
    for surface in fs::read_dir(root.join("cli")).unwrap() {
        let sources = surface.unwrap().path().join("src");
        if sources.is_dir() {
            source_files(&sources, &mut files);
        }
    }
    assert!(files.len() > 100, "{}", files.len());
    let mut found = Vec::new();
    for file in files {
        let relative = file.strip_prefix(&root).unwrap().display().to_string();
        let source = fs::read_to_string(&file).unwrap();
        for line in non_test_source(&source) {
            let bare = ["println!", "print!"].iter().any(|call| {
                line.match_indices(call)
                    .any(|(at, _)| !line[..at].ends_with(|c: char| c.is_alphanumeric() || c == '_'))
            });
            if bare && !line.trim_start().starts_with("//") {
                found.push(format!("{relative}: {}", line.trim()));
            }
        }
    }
    assert!(found.is_empty(), "{found:#?}");
}

/// `eprintln!` of the standard library panics when the reader of standard error left (`2>&1 | head`),
/// in the middle of a run too. Each crate root puts one that does not in its place, before its
/// modules, and code outside those crates calls `errln!` by name.
#[test]
fn no_message_on_standard_error_can_stop_a_command() {
    let root = workspace_root();
    let shadowed = [
        "cli/enrich/src/lib.rs",
        "cli/extract/src/lib.rs",
        "cli/mcp/src/lib.rs",
        "cli/ops/src/lib.rs",
        "cli/transform/src/lib.rs",
        "core/core/src/lib.rs",
        "core/runtime/src/lib.rs",
    ];
    for relative in shadowed {
        let source = fs::read_to_string(root.join(relative)).unwrap();
        let own = source
            .find("macro_rules! eprintln")
            .unwrap_or_else(|| panic!("{relative} has no `eprintln!` of its own"));
        let first = source
            .lines()
            .find(|line| line.starts_with("mod ") || line.starts_with("pub mod "))
            .unwrap();
        assert!(own < source.find(first).unwrap(), "{relative}");
    }
    let mut found = Vec::new();
    for folder in ["cli", "core", "adapters"] {
        for member in fs::read_dir(root.join(folder)).unwrap() {
            let sources = member.unwrap().path().join("src");
            if !sources.is_dir() {
                continue;
            }
            let library = sources.join("lib.rs");
            let mut files = Vec::new();
            source_files(&sources, &mut files);
            for file in files {
                let relative = file.strip_prefix(&root).unwrap().display().to_string();
                let covered = shadowed
                    .iter()
                    .any(|own| library == root.join(own) && !relative.ends_with("src/main.rs"));
                let source = fs::read_to_string(&file).unwrap();
                for line in non_test_source(&source) {
                    let bare = line.contains("eprintln!(") || line.contains("eprint!(");
                    if bare && !covered && !line.trim_start().starts_with("//") {
                        found.push(format!("{relative}: {}", line.trim()));
                    }
                }
            }
        }
    }
    assert!(found.is_empty(), "{found:#?}");
}
