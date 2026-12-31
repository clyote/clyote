//! What a call that reads is given, and what refuses it before a command starts.
use std::path::PathBuf;
use std::sync::Arc;

use super::{Opens, Stores, admit};
use crate::child::Running;
use crate::companion::{self, Executables};
use crate::confine::{Refusal, Workdir};
use crate::guard::{NOT_ALLOWED, Policy};
use crate::places::destination_allowed;
use crate::redact::Mask;
use crate::tools::Server;
use clyote_core::product::env::{DOTENV_NAMES, SECRET_REFS};
use serde_json::json;

/// A project of its own with the Pipeline `orders` and the server that reads it.
struct Project {
    root: PathBuf,
    server: Server,
}

impl Project {
    fn new(name: &str, document: &str, locations: &[&str], secret_env: &str) -> Self {
        let root =
            std::env::temp_dir().join(format!("clyote-mcp-stores-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("pipelines")).unwrap();
        std::fs::write(
            root.join("pipelines/orders.yaml"),
            format!("id: orders\n{document}"),
        )
        .unwrap();
        let mut policy = Policy::open();
        policy.locations = locations.iter().map(|entry| (*entry).to_owned()).collect();
        let server = Server {
            workdir: Workdir::open(&root).unwrap(),
            allow_effects: false,
            clyote: companion::beside("/nonexistent/clyote"),
            companions: Executables::default(),
            feature_commands: Default::default(),
            environment: vec![(DOTENV_NAMES.into(), secret_env.into())],
            mask: Mask::new(&[]),
            running: Arc::new(Running::default()),
            policy,
            audit: None,
        };
        Self { root, server }
    }

    fn admit(&self, stage: Option<&str>) -> Result<Stores, Refusal> {
        let path = self.server.workdir.root().join("pipelines/orders.yaml");
        let opens = stage.map_or(Opens::All, Opens::Table);
        admit(&self.server, &path, opens, "pipeline")
    }

    /// The message of the refusal of a call with no stage.
    fn refused(&self) -> String {
        let refusal = self.admit(None).expect_err("the call is refused");
        assert_eq!(refusal.code, NOT_ALLOWED);
        refusal.message
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

const WAREHOUSE: &str = "destination:\n  manifest: postgres\n  config: {host: db.internal, port: 5432, database: shop, user: reader}\n  secrets: {password_secret: \"env:PGPASS\"}\n";

#[test]
fn a_postgres_password_goes_only_to_the_whole_place_that_is_listed() {
    let unlisted = Project::new("unlisted", WAREHOUSE, &[], "PGPASS");
    let message = unlisted.refused();
    assert!(
        message.contains("--allow-destination-location db.internal:5432/shop/public"),
        "{message}"
    );
    for (name, entry) in [
        ("host", "other.internal/shop/public"),
        ("port", "db.internal:6432/shop/public"),
        ("database", "db.internal/sales/public"),
        ("schema", "db.internal/shop/private"),
        // `host/name` names a schema for the other tools, and allows no read.
        ("two-parts", "db.internal/public"),
        ("two-parts-database", "db.internal/shop"),
    ] {
        let project = Project::new(name, WAREHOUSE, &[entry], "PGPASS");
        let message = project.refused();
        assert!(
            message.contains("db.internal:5432/shop/public"),
            "{entry}: {message}"
        );
    }
    for (name, entry) in [
        ("whole", "db.internal/shop/public"),
        ("whole-port", "db.internal:5432/shop/public/"),
    ] {
        let project = Project::new(name, WAREHOUSE, &[entry], "PGPASS");
        let stores = project.admit(None).unwrap();
        assert_eq!(
            stores.env_names.iter().collect::<Vec<_>>(),
            ["PGPASS"],
            "{entry}"
        );
        assert!(!stores.google && !stores.aws && !stores.azure, "{entry}");
    }
}

/// A block without `port` is on 5432, and an entry without a port names that port alone, for a
/// destination and for the place of its control records.
#[test]
fn an_entry_without_a_port_allows_the_default_port_alone() {
    let project = Project::new("ports", WAREHOUSE, &[], "");
    let allowed = |port: Option<u16>, entry: &str, control: bool| {
        let mut server = json!({"host": "db.internal", "database": "shop"});
        if let Some(port) = port {
            server["port"] = json!(port);
        }
        let (kind, block) = if control {
            server["type"] = json!("postgres");
            server["target_schema"] = json!("public");
            (
                "gcs",
                json!({"manifest": "gcs", "config": {"bucket": "rows", "control": server}}),
            )
        } else {
            (
                "postgres",
                json!({"manifest": "postgres", "config": server}),
            )
        };
        let entries = [entry.to_owned(), "gs://rows".to_owned()];
        destination_allowed(
            &project.server.workdir,
            &entries,
            project.server.workdir.root(),
            kind,
            &block,
        )
        .is_ok()
    };
    for control in [false, true] {
        for (port, entry, expected) in [
            (None, "db.internal/shop/public", true),
            (None, "db.internal:5432/shop/public", true),
            (None, "db.internal:6432/shop/public", false),
            (Some(5432), "db.internal/shop/public", true),
            (Some(6432), "db.internal:6432/shop/public", true),
            (Some(6432), "db.internal/shop/public", false),
            (Some(6432), "db.internal:5432/shop/public", false),
        ] {
            assert_eq!(
                allowed(port, entry, control),
                expected,
                "{port:?} {entry} {control}"
            );
        }
    }
    // The shorter entries of the tools that write keep the same rule.
    assert!(allowed(None, "db.internal:5432/shop", false));
    assert!(!allowed(Some(6432), "db.internal/shop", false));
    assert!(allowed(Some(6432), "db.internal:6432/shop", false));
}

/// Every type whose block has a `port`, as the destination manifests declare it, keeps one rule:
/// an entry without a port names the default port of its type.
#[test]
fn an_entry_without_a_port_names_the_default_port_of_its_type() {
    let project = Project::new("typed-ports", WAREHOUSE, &[], "");
    let manifests = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../destinations");
    let mut types = Vec::new();
    for folder in std::fs::read_dir(manifests).unwrap() {
        let file = folder.unwrap().path().join("manifest.yaml");
        let Ok(manifest) = clyote_core::read_document_value(&file, "destination") else {
            continue;
        };
        let kind = manifest["destination_type"].as_str().unwrap().to_owned();
        let Some(port) = manifest.pointer("/config_schema/properties/port") else {
            continue;
        };
        let default = u16::try_from(port["default"].as_u64().unwrap()).unwrap();
        let allowed = |port: Option<u16>, entry: &str| {
            let mut fields = json!({"host": "db.internal", "database": "shop"});
            if let Some(port) = port {
                fields["port"] = json!(port);
            }
            destination_allowed(
                &project.server.workdir,
                &[entry.to_owned()],
                project.server.workdir.root(),
                &kind,
                &json!({"manifest": kind, "config": fields}),
            )
            .is_ok()
        };
        let (bare, named, other) = (
            "db.internal/shop",
            format!("db.internal:{default}/shop"),
            format!("db.internal:{}/shop", default + 1),
        );
        for (port, entry, expected) in [
            (None, bare, true),
            (None, named.as_str(), true),
            (None, other.as_str(), false),
            (Some(default), bare, true),
            (Some(default), named.as_str(), true),
            (Some(default), other.as_str(), false),
            (Some(default + 1), bare, false),
            (Some(default + 1), named.as_str(), false),
            (Some(default + 1), other.as_str(), true),
        ] {
            assert_eq!(allowed(port, entry), expected, "{kind} {port:?} {entry}");
        }
        types.push(kind);
    }
    types.sort();
    assert_eq!(types, ["mssql", "mysql", "postgres"]);
}

/// The last group of an IPv6 address is not a port: an entry writes the address in brackets, and
/// one written without them names no server.
#[test]
fn an_ipv6_address_is_never_taken_for_another_with_a_port() {
    let project = Project::new("ipv6", WAREHOUSE, &[], "");
    let allowed = |kind: &str, host: &str, port: Option<u16>, entry: &str| {
        let mut fields = json!({"host": host, "database": "shop", "target_schema": "public"});
        if let Some(port) = port {
            fields["port"] = json!(port);
        }
        destination_allowed(
            &project.server.workdir,
            &[entry.to_owned()],
            project.server.workdir.root(),
            kind,
            &json!({"manifest": kind, "config": fields}),
        )
        .is_ok()
    };
    let (short, long) = ("2001:db8::1", "2001:db8::1:5432");
    for (host, port, entry, expected) in [
        (short, Some(5432), "[2001:db8::1]:5432/shop/public", true),
        (short, None, "[2001:db8::1]/shop/public", true),
        (long, None, "[2001:db8::1:5432]/shop/public", true),
        (long, None, "[2001:db8::1]:5432/shop/public", false),
        (short, Some(5432), "[2001:db8::1:5432]/shop/public", false),
        (short, Some(5432), "2001:db8::1:5432/shop/public", false),
        (long, None, "2001:db8::1:5432/shop/public", false),
    ] {
        assert_eq!(
            allowed("postgres", host, port, entry),
            expected,
            "{host} {port:?} {entry}"
        );
    }
    assert!(allowed(
        "mysql",
        short,
        Some(3306),
        "[2001:db8::1]:3306/public"
    ));
    assert!(!allowed(
        "mysql",
        "2001:db8::1:3306",
        None,
        "[2001:db8::1]:3306/public"
    ));
}

/// A tool that writes says the entry to add for a database server that no entry names, which for
/// a port that is not the default of its type holds the port.
#[test]
fn the_refusal_of_a_database_on_another_port_says_the_entry() {
    let control = "destination:\n  manifest: gcs\n  config:\n    bucket: rows\n    control: {type: postgres, host: db.internal, port: 6432, database: ctl, target_schema: state}\n";
    let own = "destination:\n  manifest: postgres\n  config: {host: db.internal, port: 6432, database: shop, user: writer}\n  secrets: {password_secret: \"env:PGPASS\"}\n";
    let mysql = "destination:\n  manifest: mysql\n  config: {host: db.internal, port: 3307, database: shop, username: writer}\n";
    let mssql = "destination:\n  manifest: mssql\n  config: {host: db.internal, port: 1434, database: shop, target_schema: sales, username: writer}\n";
    for (name, document, short, entry) in [
        (
            "mysql-port",
            mysql,
            "db.internal/shop",
            "db.internal:3307/shop",
        ),
        (
            "mssql-port",
            mssql,
            "db.internal/sales",
            "db.internal:1434/sales",
        ),
        (
            "control-port",
            control,
            "db.internal/ctl",
            "db.internal:6432/ctl/state",
        ),
        (
            "own-port",
            own,
            "db.internal/shop",
            "db.internal:6432/shop/public",
        ),
    ] {
        let listed = Project::new(name, document, &["gs://rows", short], "");
        let path = listed.server.workdir.root().join("pipelines/orders.yaml");
        let refusal = crate::guard::listed(&listed.server, &path, "pipeline")
            .expect_err("the call is refused");
        assert!(
            refusal
                .message
                .ends_with(&format!("--allow-destination-location {entry}.")),
            "{name}: {}",
            refusal.message
        );
        // A call that reads says the same entry.
        let message = listed.refused();
        assert!(
            message.ends_with(&format!("--allow-destination-location {entry}.")),
            "{name}: {message}"
        );
        let allowed = Project::new(
            &format!("{name}-added"),
            document,
            &["gs://rows", short, entry],
            "",
        );
        let path = allowed.server.workdir.root().join("pipelines/orders.yaml");
        assert_eq!(
            crate::guard::listed(&allowed.server, &path, "pipeline").map_err(|no| no.message),
            Ok(()),
            "{name}"
        );
    }
}

/// A bucket with its scheme takes a prefix in an entry, as a container and an address do.
#[test]
fn an_entry_may_name_a_prefix_of_a_bucket_with_its_scheme() {
    let project = Project::new("prefixes", WAREHOUSE, &[], "");
    for (kind, scheme) in [("s3", "s3"), ("gcs", "gs")] {
        let block =
            json!({"manifest": kind, "config": {"bucket": "warehouse", "path": "sales/2026"}});
        let allowed = |entry: String| {
            destination_allowed(
                &project.server.workdir,
                &[entry],
                project.server.workdir.root(),
                kind,
                &block,
            )
            .is_ok()
        };
        for entry in [
            format!("{scheme}://warehouse"),
            format!("{scheme}://warehouse/sales"),
            format!("{scheme}://warehouse/sales/2026/"),
            "warehouse".to_owned(),
            "warehouse/sales".to_owned(),
        ] {
            assert!(allowed(entry.clone()), "{entry}");
        }
        for entry in [
            format!("{scheme}://warehouse/sale"),
            format!("{scheme}://warehouse/other"),
            format!("{scheme}://ware"),
        ] {
            assert!(!allowed(entry.clone()), "{entry}");
        }
    }
}

#[test]
fn a_schema_in_the_list_never_allows_a_database_of_that_name() {
    let sales = WAREHOUSE.replace("database: shop", "database: sales");
    let project = Project::new("sales", &sales, &["db.internal/sales"], "PGPASS");
    let message = project.refused();
    assert!(
        message.contains("db.internal:5432/sales/public"),
        "{message}"
    );
}

#[test]
fn every_destination_block_is_on_the_list_also_one_the_call_does_not_read() {
    let document = "destination:\n  manifest: gcs\n  config: {bucket: rows}\ntransform:\n  clean:\n    destination:\n      manifest: gcs\n      config: {bucket: elsewhere}\n";
    let project = Project::new("stage", document, &["gs://rows"], "");
    for stage in [None, Some("clean"), Some("other")] {
        let refusal = project.admit(stage).expect_err("the call is refused");
        assert!(
            refusal.message.contains("gs://elsewhere"),
            "{stage:?}: {}",
            refusal.message
        );
    }
    let project = Project::new("stages", document, &["gs://rows", "gs://elsewhere"], "");
    assert!(project.admit(None).unwrap().google);
}

/// A call is given the secrets of the destinations it opens, and of no other.
#[test]
fn a_call_is_given_only_the_secrets_of_the_stores_it_opens() {
    let block = |host: &str, secret: &str| {
        format!(
            "manifest: postgres, config: {{host: {host}, database: shop}}, secrets: {{password_secret: \"env:{secret}\"}}"
        )
    };
    let document = format!(
        "destination: {{{}}}\ntransform:\n  clean:\n    inputs: [{{stream: items}}]\n    outputs: {{items: {{}}}}\n    destination: {{{}}}\n  down:\n    inputs: [{{stage: clean, table: items}}]\n  side:\n    inputs: [{{stream: items}}]\n",
        block("db.internal", "OWN"),
        block("stage.internal", "STAGE"),
    );
    let locations = ["db.internal/shop/public", "stage.internal/shop/public"];
    let project = Project::new("opens", &document, &locations, "OWN,STAGE");
    let path = project.server.workdir.root().join("pipelines/orders.yaml");
    for (name, stage, expected) in [
        ("query", None, &["OWN", "STAGE"][..]),
        ("export", None, &["OWN", "STAGE"]),
        ("show_run", None, &["OWN"]),
        ("show_state", None, &["OWN"]),
        ("export", Some("clean"), &["STAGE"]),
        // A stage with no destination of its own writes where the Pipeline does.
        ("export", Some("down"), &["OWN"]),
        ("status", Some("clean"), &["OWN", "STAGE"]),
        // A sample reads what the stage reads and writes to no destination.
        ("sample", Some("clean"), &["OWN"]),
        ("sample", Some("down"), &["STAGE"]),
        ("sample", Some("side"), &["OWN"]),
    ] {
        let stores = admit(&project.server, &path, Opens::of(name, stage), "pipeline")
            .unwrap_or_else(|refusal| panic!("{name} {stage:?}: {}", refusal.message));
        assert_eq!(
            stores.env_names.iter().collect::<Vec<_>>(),
            expected,
            "{name} {stage:?}"
        );
    }
}

#[test]
fn a_control_place_off_the_list_refuses_the_call() {
    let written = "destination:\n  manifest: gcs\n  config:\n    bucket: rows\n    control: {type: postgres, host: cp.internal, database: ctl, target_schema: clyote, user: reader}\n    control_secret: \"env:CTLPASS\"\n";
    let project = Project::new("control", written, &["gs://rows"], "CTLPASS");
    let message = project.refused();
    assert!(
        message.contains("--allow-destination-location cp.internal/ctl/clyote"),
        "{message}"
    );
    let project = Project::new(
        "control-listed",
        written,
        &["gs://rows", "cp.internal/ctl/clyote"],
        "CTLPASS",
    );
    let stores = project.admit(None).unwrap();
    assert_eq!(stores.env_names.iter().collect::<Vec<_>>(), ["CTLPASS"]);

    // The `control` of `settings.yaml` is read by the command, so it is held to the list too.
    let beside = Project::new(
        "settings",
        "destination:\n  manifest: gcs\n  config: {bucket: rows}\n",
        &["gs://rows"],
        "CTLPASS",
    );
    assert!(beside.admit(None).is_ok());
    std::fs::write(
        beside.root.join("settings.yaml"),
        "control: {type: postgres, host: cp.internal, database: ctl, target_schema: clyote, user: reader}\ncontrol_secret: \"env:CTLPASS\"\n",
    )
    .unwrap();
    let message = beside.refused();
    assert!(message.contains("cp.internal/ctl/clyote"), "{message}");
}

#[test]
fn an_address_of_the_documents_own_and_a_secret_need_the_list() {
    let endpoint = "destination:\n  manifest: s3\n  config: {bucket: rows, endpoint: \"https://objects.internal\"}\n";
    let project = Project::new("endpoint", endpoint, &[], "");
    let message = project.refused();
    assert!(
        message.contains("--allow-destination-location https://objects.internal/rows"),
        "{message}"
    );
    let project = Project::new(
        "endpoint-listed",
        endpoint,
        &["https://objects.internal/rows"],
        "",
    );
    assert!(project.admit(None).unwrap().aws);

    // At its provider's address and with no secret, no list is needed.
    let project = Project::new(
        "provider",
        "destination:\n  manifest: s3\n  config: {bucket: rows}\n",
        &[],
        "",
    );
    assert!(project.admit(None).unwrap().aws);

    let signed = "destination:\n  manifest: azure_blob\n  config: {account: acme, container: rows}\n  secrets: {secret: \"env:SIGNATURE\"}\n";
    let project = Project::new("azure", signed, &[], "SIGNATURE");
    let message = project.refused();
    assert!(
        message.contains("--allow-destination-location azure://acme/rows"),
        "{message}"
    );
    let project = Project::new("azure-listed", signed, &["azure://acme/rows"], "SIGNATURE");
    assert!(project.admit(None).unwrap().azure);
}

#[test]
fn a_secret_of_the_source_is_not_given_to_a_read() {
    for (name, source, destination) in [
        ("env", "env:SHARED", "env:SHARED"),
        // `env:NAME@1` is the resolved form of `env:NAME`: one variable.
        ("env-source-resolved", "env:SHARED@1", "env:SHARED"),
        ("env-destination-resolved", "env:SHARED", "env:SHARED@1"),
        ("aws", "awssm:orders#token", "awssm:orders#password"),
        (
            "gcp",
            "projects/p/secrets/s/versions/1",
            "projects/p/secrets/s/versions/2",
        ),
    ] {
        let document = format!(
            "source:\n  manifest: orders\n  secrets: {{token: \"{source}\"}}\n{}",
            WAREHOUSE.replace("env:PGPASS", destination)
        );
        let project = Project::new(
            &format!("reuse-{name}"),
            &document,
            &["db.internal/shop/public"],
            "SHARED",
        );
        let message = project.refused();
        assert!(
            message.contains("which the source of this Pipeline also uses"),
            "{name}: {message}"
        );
    }
}

#[test]
fn the_resolved_form_of_a_reference_names_the_same_variable() {
    let resolved = WAREHOUSE.replace("env:PGPASS", "env:PGPASS@1");
    let project = Project::new(
        "resolved",
        &resolved,
        &["db.internal/shop/public"],
        "PGPASS",
    );
    let stores = project.admit(None).unwrap();
    assert_eq!(stores.env_names.iter().collect::<Vec<_>>(), ["PGPASS"]);
}

#[test]
fn a_variable_the_server_was_not_given_is_named_and_its_value_is_not() {
    let project = Project::new("missing", WAREHOUSE, &["db.internal/shop/public"], "OTHER");
    let message = project.refused();
    assert!(message.contains("--secret-env PGPASS"), "{message}");
}

#[test]
fn a_read_may_resolve_only_the_references_that_are_listed() {
    let mut project = Project::new("references", WAREHOUSE, &[], "");
    let stores = Stores {
        references: ["awssm:listed", "awssm:other"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        ..Stores::default()
    };
    assert_eq!(
        stores.allowed_references(&project.server),
        ["awssm:listed", "awssm:other"]
    );
    project
        .server
        .environment
        .push((SECRET_REFS.into(), "awssm:listed".into()));
    assert_eq!(stores.allowed_references(&project.server), ["awssm:listed"]);
}

#[test]
fn the_tools_that_write_keep_the_two_part_place_and_take_the_whole_one() {
    let project = Project::new("run", WAREHOUSE, &[], "");
    let block =
        json!({"manifest": "postgres", "config": {"host": "db.internal", "database": "shop"}});
    let allowed = |entry: &str| {
        destination_allowed(
            &project.server.workdir,
            &[entry.to_owned()],
            project.server.workdir.root(),
            "postgres",
            &block,
        )
        .is_ok()
    };
    // `host/schema`, where the schema is `target_schema`, else `database`, as before.
    assert!(allowed("db.internal/shop"));
    assert!(allowed("db.internal/shop/public"));
    assert!(!allowed("db.internal/shop/private"));
    assert!(!allowed("db.internal/public"));
}

#[test]
fn each_type_says_which_cloud_and_which_secrets_the_read_needs() {
    let none = Stores::default();
    let cloud = |google, aws, azure| Stores {
        google,
        aws,
        azure,
        ..Stores::default()
    };
    let named = |name: &str| [name.to_owned()].into();
    for (name, destination, expected) in [
        (
            "local",
            "manifest: local\n  config: {path: data}",
            none.clone(),
        ),
        (
            "duckdb",
            "manifest: duckdb\n  config: {path: data.duckdb}",
            none,
        ),
        (
            "gcs",
            "manifest: gcs\n  config: {bucket: rows}",
            cloud(true, false, false),
        ),
        (
            "s3",
            "manifest: s3\n  config: {bucket: rows}",
            cloud(false, true, false),
        ),
        (
            "azure",
            "manifest: azure_blob\n  config: {account: acme, container: rows}",
            cloud(false, false, true),
        ),
        (
            "postgres",
            "manifest: postgres\n  config: {host: db.internal, database: shop}\n  secrets: {password_secret: \"env:PGPASS\"}",
            Stores {
                env_names: named("PGPASS"),
                ..Stores::default()
            },
        ),
        (
            "control",
            "manifest: gcs\n  config:\n    bucket: rows\n    control: {type: postgres, host: cp.internal, database: ctl, target_schema: clyote}\n    control_secret: \"env:CTLPASS\"",
            Stores {
                google: true,
                env_names: named("CTLPASS"),
                ..Stores::default()
            },
        ),
        (
            "aws-secret",
            "manifest: postgres\n  config: {host: db.internal, database: shop}\n  secrets: {password_secret: \"awssm:orders#password\"}",
            Stores {
                aws: true,
                references: named("awssm:orders#password"),
                ..Stores::default()
            },
        ),
    ] {
        let project = Project::new(
            &format!("type-{name}"),
            &format!("destination:\n  {destination}\n"),
            &[
                "db.internal/shop/public",
                "data",
                "data.duckdb",
                "gs://rows",
                "s3://rows",
                "azure://acme/rows",
                "cp.internal/ctl/clyote",
                ".",
            ],
            "PGPASS,CTLPASS",
        );
        assert_eq!(project.admit(None).unwrap(), expected, "{name}");
    }
}

/// The status tools read the records of a `databricks` or a `bigquery` destination in the bucket
/// `CLYOTE_CONTROL_BUCKET` names, so they are given it and its login. A `control` block of
/// `databricks` names another place, and then they are not.
#[test]
fn the_records_in_the_control_bucket_are_read_with_the_google_login() {
    for (name, destination, google) in [
        ("databricks", "manifest: databricks\n  config: {}", true),
        ("bigquery", "manifest: bigquery\n  config: {}", true),
        (
            "databricks-elsewhere",
            "manifest: databricks\n  config:\n    control: {type: s3, bucket: records}",
            false,
        ),
    ] {
        let project = Project::new(
            &format!("bucket-{name}"),
            &format!("destination:\n  {destination}\n"),
            &[],
            "",
        );
        let path = project.server.workdir.root().join("pipelines/orders.yaml");
        for tool in ["status", "list_runs", "show_run", "show_state"] {
            let stores = admit(&project.server, &path, Opens::of(tool, None), "pipeline")
                .unwrap_or_else(|refusal| panic!("{name} {tool}: {}", refusal.message));
            assert_eq!(stores.google, google, "{name} {tool}");
        }
    }
}

#[test]
fn the_sample_of_a_stage_is_given_the_google_login_for_a_source_in_cloud_storage() {
    let document = "source:\n  manifest: raw\ndestination:\n  manifest: local\n  config: {path: data, format: parquet}\ntransform:\n  clean:\n    inputs: [{stream: orders}]\n    outputs: {}\n";
    let files = "api_version: clyote/v1\nkind: files\nformat: parquet\nstreams:\n  - name: orders\n    path: ";
    let view = "api_version: clyote/v1\nkind: clyote-view\nstreams: [{name: orders}]\norigin: ";
    for (name, manifest, google) in [
        (
            "files-bucket",
            format!("{files}gs://raw-bucket/orders/\n"),
            true,
        ),
        (
            "files-folder",
            format!("{files}file:///srv/orders/\n"),
            false,
        ),
        (
            "view-bucket",
            format!("{view}{{pipeline_id: raw, bucket: raw-bucket}}\n"),
            true,
        ),
        (
            "view-folder",
            format!("{view}{{pipeline_id: raw, path: data}}\n"),
            false,
        ),
    ] {
        let project = Project::new(name, document, &[], "");
        std::fs::create_dir_all(project.root.join("manifests/raw")).unwrap();
        std::fs::write(project.root.join("manifests/raw/manifest.yaml"), manifest).unwrap();
        let path = project.server.workdir.root().join("pipelines/orders.yaml");
        let opens = Opens::of("sample", Some("clean"));
        let stores = admit(&project.server, &path, opens, "pipeline").expect("the call is taken");
        assert_eq!(stores.google, google, "{name}");
        // Only the sample reads the source: a query of the stage's tables does not.
        let opens = Opens::of("query", Some("clean"));
        let stores = admit(&project.server, &path, opens, "pipeline").expect("the call is taken");
        assert!(!stores.google, "{name}");
    }
}

/// A `view` source whose `origin` has a `control_secret` sends it where `origin.control` says:
/// the sample of a stage and a run are held to the list for that place alone, and of the secrets
/// the server may read the sample is given that one. With a list, the place is held to it without
/// a secret too. The bucket of the rows is a source, and no entry names it.
#[test]
fn the_records_of_a_view_are_a_place_of_the_list() {
    const SECRET: &str = "projects/p/secrets/ctl/versions/1";
    const PLACE: &str = "cp.internal/ctl/clyote";
    let listed = [SECRET, "projects/p/secrets/other/versions/1"].join("\n");
    let document = "source:\n  manifest: raw\ndestination:\n  manifest: local\n  config: {path: data, format: parquet}\ntransform:\n  clean:\n    inputs: [{stream: orders}]\n";
    let project = |name: &str, origin: &str| {
        let mut project = Project::new(name, document, &[], "");
        let manifest = format!(
            "api_version: clyote/v1\nkind: clyote-view\nstreams: [{{name: orders}}]\norigin: {origin}\n"
        );
        std::fs::create_dir_all(project.root.join("manifests/raw")).unwrap();
        std::fs::write(project.root.join("manifests/raw/manifest.yaml"), manifest).unwrap();
        project
            .server
            .environment
            .push((SECRET_REFS.into(), listed.clone().into()));
        project
    };
    let pipeline = |project: &Project| project.server.workdir.root().join("pipelines/orders.yaml");
    let ask = |project: &mut Project, tool: &str, locations: &[&str]| {
        project.server.policy.locations =
            locations.iter().map(|entry| (*entry).to_owned()).collect();
        let opens = Opens::of(tool, Some("clean"));
        admit(&project.server, &pipeline(project), opens, "pipeline")
    };
    let run = |project: &mut Project, locations: &[&str]| {
        project.server.policy.locations =
            locations.iter().map(|entry| (*entry).to_owned()).collect();
        crate::guard::listed(&project.server, &pipeline(project), "pipeline")
    };
    let refused = |refusal: Refusal| {
        assert_eq!(refusal.code, NOT_ALLOWED);
        assert!(
            refusal
                .message
                .contains(&format!("--allow-destination-location {PLACE}")),
            "{}",
            refusal.message
        );
    };

    let mut signed = project(
        "origin-signed",
        &format!(
            "{{pipeline_id: raw, bucket: raw-bucket, control: {{type: postgres, host: cp.internal, database: ctl, target_schema: clyote, username: reader}}, control_secret: \"{SECRET}\"}}"
        ),
    );
    let root = signed.server.workdir.root().display().to_string();
    // The secret needs the list, with or without one.
    refused(ask(&mut signed, "sample", &[]).expect_err("no list"));
    refused(ask(&mut signed, "sample", &[&root]).expect_err("the place is not listed"));
    refused(run(&mut signed, &[&root]).expect_err("the place is not listed"));
    // The bucket of the view is not asked for.
    let stores = ask(&mut signed, "sample", &[&root, PLACE]).expect("the place is listed");
    assert_eq!(stores.allowed_references(&signed.server), [SECRET]);
    assert!(run(&mut signed, &[&root, PLACE]).is_ok());
    // A run without a list is judged by none, as for a destination.
    assert!(run(&mut signed, &[]).is_ok());
    // A read of what was committed does not open the view.
    let stores = ask(&mut signed, "query", &[]).expect("the origin is not opened");
    assert!(stores.allowed_references(&signed.server).is_empty());

    // Without a `control` block the records are with the rows, which are not judged.
    let mut plain = project("origin-bucket", "{pipeline_id: raw, bucket: raw-bucket}");
    let root = plain.server.workdir.root().display().to_string();
    let stores = ask(&mut plain, "sample", &[&root]).expect("nothing of the origin is judged");
    assert!(stores.google && !stores.aws);
    assert!(run(&mut plain, &[&root]).is_ok());

    // The place of the records is judged by a list also where no secret signs in.
    for (name, control, entry, others) in [
        (
            "origin-s3",
            "{type: s3, bucket: records}",
            "s3://records",
            &["gs://records", "s3://record", "gs://raw-bucket"][..],
        ),
        (
            "origin-endpoint",
            "{type: s3, bucket: records, endpoint: \"https://objects.internal\"}",
            "https://objects.internal/records",
            &["s3://records", "https://objects.internal/other"],
        ),
        (
            "origin-postgres",
            "{type: postgres, host: cp.internal, port: 6432, database: ctl}",
            "cp.internal:6432/ctl/clyote",
            &["cp.internal/ctl/clyote", "cp.internal:6432/other"],
        ),
    ] {
        let origin = format!("{{pipeline_id: raw, bucket: raw-bucket, control: {control}}}");
        let mut open = project(name, &origin);
        let root = open.server.workdir.root().display().to_string();
        for other in std::iter::once(root.as_str()).chain(others.iter().copied()) {
            for refusal in [
                ask(&mut open, "sample", &[&root, other]).expect_err(name),
                run(&mut open, &[&root, other]).expect_err(name),
            ] {
                assert_eq!(refusal.code, NOT_ALLOWED);
                assert!(
                    refusal
                        .message
                        .ends_with(&format!("--allow-destination-location {entry}.")),
                    "{name}: {}",
                    refusal.message
                );
                assert!(!refusal.message.contains("secret"), "{}", refusal.message);
            }
        }
        // Started with that entry, the server takes the call.
        ask(&mut open, "sample", &[&root, entry]).expect(name);
        assert!(run(&mut open, &[&root, entry]).is_ok(), "{name}");
        // A server without a list judges no place that no secret signs in to.
        ask(&mut open, "sample", &[]).expect(name);
        assert!(run(&mut open, &[]).is_ok(), "{name}");
    }
    let origin = "{pipeline_id: raw, bucket: raw-bucket, control: {type: s3, bucket: records}}";
    let mut records = project("origin-records", origin);
    let root = records.server.workdir.root().display().to_string();
    let stores = ask(&mut records, "sample", &[&root, "s3://records"]).expect("listed");
    assert!(stores.aws);
}

/// The sample of a stage that reads a `files` or `view` source writes nothing and opens no
/// destination, so it asks for neither its secret nor its place. A stage that reads what another
/// stage wrote there does.
#[test]
fn a_sample_of_a_source_read_as_it_is_opens_no_destination() {
    let document = "source:\n  manifest: raw\ndestination:\n  manifest: gcs\n  config:\n    bucket: rows\n    control: {type: postgres, host: cp.internal, database: ctl, target_schema: clyote}\n    control_secret: \"env:CTLPASS\"\ntransform:\n  clean:\n    inputs: [{stream: orders}]\n    outputs: {orders: {}}\n  totals:\n    inputs: [{stage: clean, table: orders}]\n    outputs: {}\n";
    let files = "api_version: clyote/v1\nkind: files\nformat: parquet\nstreams:\n  - name: orders\n    path: file:///srv/orders/\n";
    let view = "api_version: clyote/v1\nkind: clyote-view\nstreams: [{name: orders}]\norigin: {pipeline_id: raw, path: data}\n";
    for (name, manifest) in [("as-it-is-files", files), ("as-it-is-view", view)] {
        let project = Project::new(name, document, &[], "");
        std::fs::create_dir_all(project.root.join("manifests/raw")).unwrap();
        std::fs::write(project.root.join("manifests/raw/manifest.yaml"), manifest).unwrap();
        let path = project.server.workdir.root().join("pipelines/orders.yaml");
        let sample = |stage| {
            admit(
                &project.server,
                &path,
                Opens::of("sample", Some(stage)),
                "pipeline",
            )
        };
        let stores =
            sample("clean").unwrap_or_else(|refusal| panic!("{name}: {}", refusal.message));
        assert!(stores.env_names.is_empty(), "{name}");
        let refusal = sample("totals").expect_err("it reads the destination");
        assert_eq!(refusal.code, NOT_ALLOWED, "{name}: {}", refusal.message);
    }
}

/// The entries a refusal gives name the address of its own of a catalog too: started with them,
/// the call is taken.
#[test]
fn the_entries_of_a_refusal_name_an_address_of_a_catalog() {
    let document = "destination:\n  manifest: gcs\n  config:\n    bucket: rows\n    iceberg:\n      catalog: {uri: \"https://catalog.example/api\"}\n";
    let project = Project::new("catalog", document, &["gs://rows"], "");
    let message = project.refused();
    assert!(
        message.contains("--allow-destination-location https://catalog.example"),
        "{message}"
    );
    let listed = ["gs://rows", "https://catalog.example"];
    let project = Project::new("catalog-listed", document, &listed, "");
    project.admit(None).expect("the call is taken");
}
