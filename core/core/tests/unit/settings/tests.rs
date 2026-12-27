use super::*;
use serde_json::json;

const FULL: &str = "api_version: clyote/v1
kind: settings
control:
  type: gcs
  bucket: acme-control
  prefix: state
telemetry:
  endpoint: https://otel.example.com:4318
  headers_secret: env:OTEL_HEADERS
notify:
  - url: env:ALERT_WEBHOOK_URL
    on:
      - failure
enrich:
  token_limit: 1000000
  token_limit_period: month
  token_ledger: gs://acme-control/tokens
log:
  level: warn
  format: json
secrets:
  expiry_notice_days: 30
resources:
  instance_memory_bytes: 2147483648
serve:
  bind: 0.0.0.0
  port: 8080
  max_active_runs: 2
";

const HEAD: &str = "api_version: clyote/v1\nkind: settings\n";

fn parse(text: &str) -> Result<Settings, ValidationFailure> {
    Settings::parse(text.as_bytes(), Path::new("/work/settings.yaml"))
}

fn codes(text: &str) -> Vec<(&'static str, String)> {
    parse(text)
        .unwrap_err()
        .0
        .into_iter()
        .map(|error| (error.code, error.path))
        .collect()
}

fn folder(name: &str) -> PathBuf {
    let folder =
        std::env::temp_dir().join(format!("clyote-settings-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(folder.join("pipelines")).unwrap();
    folder
}

#[test]
fn every_key_is_read() {
    let settings = parse(FULL).unwrap();
    let (control, secret) = settings.control().unwrap();
    assert_eq!(control["bucket"], "acme-control");
    assert_eq!(secret, None);
    assert_eq!(
        settings.telemetry_endpoint(),
        Some("https://otel.example.com:4318")
    );
    assert_eq!(
        settings.telemetry_headers_secret(),
        Some("env:OTEL_HEADERS")
    );
    assert_eq!(
        settings.notify().unwrap()[0]["url"],
        "env:ALERT_WEBHOOK_URL"
    );
    assert_eq!(
        settings.token_variable("CLYOTE_TOKEN_LIMIT"),
        Some("1000000".to_owned())
    );
    assert_eq!(
        settings.token_variable("CLYOTE_TOKEN_LIMIT_PERIOD"),
        Some("month".to_owned())
    );
    assert_eq!(
        settings.token_variable("CLYOTE_TOKEN_LEDGER"),
        Some("gs://acme-control/tokens".to_owned())
    );
    assert_eq!(settings.token_variable("CLYOTE_CONTROL_BUCKET"), None);
    assert_eq!(settings.log_level(), Some("warn"));
    assert_eq!(settings.log_format(), Some("json"));
    assert_eq!(settings.expiry_notice_days(), Some(30));
    assert_eq!(settings.instance_memory_bytes(), Some(2_147_483_648));
    assert_eq!(settings.dedup_spill_dir(), None);
    assert_eq!(settings.serve_bind(), Some("0.0.0.0"));
    assert_eq!(settings.serve_port(), Some(8080));
    assert_eq!(settings.serve_max_active_runs(), Some(2));
    // A file with no default at all is a file of settings too.
    assert!(parse(HEAD).unwrap().control().is_none());
}

#[test]
fn a_key_the_file_does_not_know_is_refused_wherever_it_is() {
    for (more, path) in [
        ("controls: 1\n", "/controls"),
        (
            "control:\n  type: gcs\n  bucket: b\n  password: x\n",
            "/control/password",
        ),
        ("telemetry:\n  headers: x\n", "/telemetry/headers"),
        ("enrich:\n  limit: 1\n", "/enrich/limit"),
    ] {
        let found = codes(&format!("{HEAD}{more}"));
        assert!(
            found.contains(&("CLY-DOCUMENT-UNKNOWN-FIELD", path.to_owned())),
            "{more:?}: {found:?}"
        );
    }
}

#[test]
fn a_value_in_the_place_of_a_reference_is_refused_and_not_repeated() {
    for (more, path) in [
        (
            "control:\n  type: postgres\n  host: h\n  database: d\ncontrol_secret: postgres://u:canary@h/d\n",
            "/control_secret",
        ),
        (
            "telemetry:\n  endpoint: https://otel.example.com\n  headers_secret: api-key=canary\n",
            "/telemetry/headers_secret",
        ),
    ] {
        let failure = parse(&format!("{HEAD}{more}")).unwrap_err();
        assert!(
            failure
                .0
                .iter()
                .any(|error| error.code == "CLY-INLINE-SECRET" && error.path == path),
            "{failure:?}"
        );
        assert!(!format!("{failure:?}").contains("canary"), "{failure:?}");
    }
}

#[test]
fn an_address_with_a_credential_is_refused_and_not_repeated() {
    let endpoint = |value: &str| {
        format!("control:\n  type: s3\n  bucket: acme-control\n  endpoint: \"{value}\"\n")
    };
    let ledger = |value: &str| format!("enrich:\n  token_ledger: \"{value}\"\n");
    let settings_invalid = ("CLY-SETTINGS-INVALID", "/enrich/token_ledger");
    let control_invalid = ("CLY-CONTROL-LOCATION-INVALID", "/control/endpoint");
    for (more, (code, path)) in [
        (
            endpoint("https://user:canary@store.example"),
            control_invalid,
        ),
        (
            endpoint("https://store.example/?key=canary"),
            control_invalid,
        ),
        (endpoint("https://store.example/#canary"), control_invalid),
        (ledger("postgres://user:canary@db/tokens"), settings_invalid),
        (ledger("s3://acme/tokens?key=canary"), settings_invalid),
        (ledger("az://account/container#canary"), settings_invalid),
        (ledger("gs://user:canary@acme/tokens"), settings_invalid),
    ] {
        let text = format!("{HEAD}{more}");
        assert_eq!(codes(&text), [(code, path.to_owned())], "{more:?}");
        let said = format!("{:?}", parse(&text).unwrap_err());
        assert!(!said.contains("canary"), "{said}");
    }
    // A released `gs://` ledger may have these characters in its prefix.
    for value in ["gs://acme-control/tokens@eu", "gs://acme-control/a#b?c"] {
        assert!(
            parse(&format!("{HEAD}{}", ledger(value))).is_ok(),
            "{value}"
        );
    }
}

#[test]
fn what_is_not_a_settings_file_or_not_of_its_type_is_refused() {
    assert_eq!(
        codes("api_version: clyote/v1\nkind: pipeline\n"),
        [("CLY-DOCUMENT-KIND-INVALID", "/kind".to_owned())]
    );
    assert_eq!(
        codes("api_version: clyote/v2\nkind: settings\n"),
        [("CLY-DOCUMENT-VERSION-INVALID", "/api_version".to_owned())]
    );
    for (more, path) in [
        ("control: gs://acme-control\n", "/control"),
        (
            "control:\n  type: postgres\n  host: h\n  database: d\n  port: five\n",
            "/control/port",
        ),
        ("control_secret: env:PASSWORD\n", "/control_secret"),
        (
            "telemetry:\n  endpoint: https://user@otel.example.com\n",
            "/telemetry/endpoint",
        ),
        (
            "telemetry:\n  headers_secret: env:OTEL_HEADERS\n",
            "/telemetry/headers_secret",
        ),
        ("enrich:\n  token_limit: 0\n", "/enrich/token_limit"),
        (
            "enrich:\n  token_limit_period: week\n",
            "/enrich/token_limit_period",
        ),
        ("enrich:\n  token_ledger: tokens\n", "/enrich/token_ledger"),
    ] {
        assert_eq!(
            codes(&format!("{HEAD}{more}")),
            [("CLY-SETTINGS-INVALID", path.to_owned())],
            "{more:?}"
        );
    }
}

#[test]
fn its_control_reaches_only_the_types_that_see_a_move_and_never_replaces_a_pipelines_own() {
    let settings = parse(FULL).unwrap();
    for (kind, takes) in [
        ("gcs", true),
        ("s3", true),
        ("azure_blob", true),
        ("bigquery", false),
        ("databricks", false),
        ("pubsub", false),
        ("kafka", false),
        ("postgres", false),
        ("local", false),
    ] {
        let written = settings.written_into(&json!({
            "destination": {"manifest": kind, "config": {}}
        }));
        assert_eq!(
            written["destination"]["config"].get("control").is_some(),
            takes,
            "{kind}"
        );
        let mut merged = json!({"type": kind});
        settings.apply_to_destination(kind, &mut merged);
        assert_eq!(merged.get("control").is_some(), takes, "{kind}");
    }
    let own = json!({
        "destination": {"manifest": "gcs", "config": {"control": {"type": "gcs", "bucket": "own"}}},
        "notify": [{"url": "env:OWN"}]
    });
    assert_eq!(settings.written_into(&own), own);
    // A secret of the Pipeline alone says its records are somewhere the Pipeline knows.
    let secret = json!({
        "destination": {"manifest": "gcs", "secrets": {"control_secret": "env:OWN"}}
    });
    assert!(
        settings.written_into(&secret)["destination"]
            .get("config")
            .is_none()
    );
}

#[test]
fn the_control_secret_goes_with_the_block_and_notify_fills_a_missing_key() {
    let settings = parse(&format!(
        "{HEAD}control:\n  type: postgres\n  host: h\n  database: d\ncontrol_secret: env:PASSWORD\nnotify:\n  - url: env:ALERT\n"
    ))
    .unwrap();
    let written = settings.written_into(&json!({
        "destination": {"manifest": "s3", "config": {"bucket": "b"}}
    }));
    assert_eq!(written["destination"]["config"]["control"]["host"], "h");
    assert_eq!(
        written["destination"]["secrets"]["control_secret"],
        "env:PASSWORD"
    );
    assert_eq!(written["notify"][0]["url"], "env:ALERT");
}

#[test]
fn the_file_is_the_one_beside_the_pipelines_folder() {
    let root = folder("beside");
    let pipeline = root.join("pipelines/orders.yaml");
    assert_eq!(of_pipeline(&pipeline).unwrap(), None);
    std::fs::write(root.join(FILE), FULL).unwrap();
    for pipeline in [
        pipeline.clone(),
        root.join("pipelines/orders/pipeline.yaml"),
    ] {
        let settings = of_pipeline(&pipeline).unwrap().unwrap();
        assert_eq!(settings.path(), root.join(FILE));
    }
    assert_eq!(of_pipeline(&root.join("orders.yaml")).unwrap(), None);
    assert!(of_folder(&root).unwrap().is_some());
    // A file that cannot be used is an error, not a folder with no file.
    std::fs::write(root.join(FILE), "kind: settings\nunknown: 1\n").unwrap();
    assert!(of_pipeline(&pipeline).is_err());
    let document = json!({"destination": {"manifest": "gcs", "config": {}}});
    assert_eq!(written_beside(&pipeline, document.clone()), document);
    // So is a link that leads nowhere.
    #[cfg(unix)]
    {
        std::fs::remove_file(root.join(FILE)).unwrap();
        std::os::unix::fs::symlink(root.join("gone.yaml"), root.join(FILE)).unwrap();
        assert!(of_pipeline(&pipeline).is_err());
        assert!(control_written_beside(&pipeline, document).is_err());
    }
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn the_control_settings_are_those_of_the_destination_manifests_and_the_schema() {
    let names: std::collections::BTreeSet<&str> =
        CONTROL_SETTINGS.iter().map(|(name, _)| *name).collect();
    let keys = |value: &Value| -> std::collections::BTreeSet<String> {
        value.as_object().unwrap().keys().cloned().collect()
    };
    let expected: std::collections::BTreeSet<String> =
        names.iter().map(|name| (*name).to_owned()).collect();
    let defaults: Vec<&str> = crate::destinations::catalog_ids()
        .into_iter()
        .filter(|id| control_applies_to(id))
        .collect();
    assert_eq!(defaults, ["azure_blob", "gcs", "s3"]);
    // `settings.yaml` reaches those three; a Pipeline writes the block on the others too.
    let mut taking = Vec::new();
    for kind in crate::destinations::catalog_ids() {
        let entry = crate::destinations::catalog_entry(kind).unwrap();
        if let Some(properties) = entry
            .manifest
            .pointer("/config_schema/properties/control/properties")
        {
            assert_eq!(keys(properties), expected, "{kind}");
            taking.push(kind);
        }
    }
    taking.sort_unstable();
    assert_eq!(
        taking,
        [
            "azure_blob",
            "bigquery",
            "databricks",
            "gcs",
            "kafka",
            "pubsub",
            "s3",
            "sheets"
        ]
    );
    let schema: Value = serde_json::from_str(
        &std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/clyote-settings.schema.json"),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        keys(&schema["properties"]["control"]["properties"]),
        expected
    );
    let top: std::collections::BTreeSet<String> =
        TOP_FIELDS.iter().map(|name| (*name).to_owned()).collect();
    assert_eq!(keys(&schema["properties"]), top);
}

#[test]
fn a_log_word_that_is_not_one_and_a_key_the_block_does_not_know_are_refused() {
    let block = |lines: &str| format!("{HEAD}log:\n{lines}");
    for (lines, path) in [
        ("  level: WARN\n", "/log/level"),
        ("  level: 2\n", "/log/level"),
        ("  format: text\n", "/log/format"),
    ] {
        assert_eq!(
            codes(&block(lines)),
            [("CLY-SETTINGS-INVALID", path.to_owned())],
            "{lines}"
        );
    }
    assert_eq!(
        codes(&block("  colour: none\n")),
        [("CLY-DOCUMENT-UNKNOWN-FIELD", "/log/colour".to_owned())]
    );
    assert_eq!(
        codes(&format!("{HEAD}log: warn\n")),
        [("CLY-SETTINGS-INVALID", "/log".to_owned())]
    );
}

#[test]
fn expiry_notice_days_is_a_number_of_days_up_to_a_year() {
    let block = |value: &str| format!("{HEAD}secrets:\n  expiry_notice_days: {value}\n");
    for value in ["0", "365"] {
        assert!(parse(&block(value)).is_ok(), "{value}");
    }
    for value in ["366", "-1", "1.5", "\"30\""] {
        assert_eq!(
            codes(&block(value)),
            [(
                "CLY-SETTINGS-INVALID",
                "/secrets/expiry_notice_days".to_owned()
            )],
            "{value}"
        );
    }
    assert_eq!(
        codes(&format!("{HEAD}secrets:\n  backend: env\n")),
        [("CLY-DOCUMENT-UNKNOWN-FIELD", "/secrets/backend".to_owned())]
    );
}

#[test]
fn resources_take_a_memory_in_range_and_an_absolute_folder() {
    let block = |lines: &str| format!("{HEAD}resources:\n{lines}");
    let folder = std::env::temp_dir().join("spill");
    let settings = parse(&block(&format!(
        "  dedup_spill_dir: {}\n",
        folder.display()
    )))
    .unwrap();
    assert_eq!(settings.dedup_spill_dir(), Some(folder.as_path()));
    for bytes in ["67108864", "1099511627776"] {
        assert!(parse(&block(&format!("  instance_memory_bytes: {bytes}\n"))).is_ok());
    }
    for bytes in ["67108863", "1099511627777", "2Gi"] {
        assert_eq!(
            codes(&block(&format!("  instance_memory_bytes: {bytes}\n"))),
            [(
                "CLY-SETTINGS-INVALID",
                "/resources/instance_memory_bytes".to_owned()
            )],
            "{bytes}"
        );
    }
    for folder in ["spill", "./spill", "7"] {
        assert_eq!(
            codes(&block(&format!("  dedup_spill_dir: {folder}\n"))),
            [(
                "CLY-SETTINGS-INVALID",
                "/resources/dedup_spill_dir".to_owned()
            )],
            "{folder}"
        );
    }
    assert_eq!(
        codes(&block("  memory_limit_bytes: 1\n")),
        [(
            "CLY-DOCUMENT-UNKNOWN-FIELD",
            "/resources/memory_limit_bytes".to_owned()
        )]
    );
}

#[test]
fn serve_takes_an_address_a_port_and_a_number_of_runs() {
    let block = |lines: &str| format!("{HEAD}serve:\n{lines}");
    for (lines, path) in [
        ("  bind: \"\"\n", "/serve/bind"),
        ("  bind: 127.0.0.1 8080\n", "/serve/bind"),
        ("  port: 0\n", "/serve/port"),
        ("  port: 65536\n", "/serve/port"),
        ("  max_active_runs: 0\n", "/serve/max_active_runs"),
        ("  max_active_runs: 4294967296\n", "/serve/max_active_runs"),
    ] {
        assert_eq!(
            codes(&block(lines)),
            [("CLY-SETTINGS-INVALID", path.to_owned())],
            "{lines}"
        );
    }
    assert_eq!(
        codes(&block("  token: env:SERVE_TOKEN\n")),
        [("CLY-DOCUMENT-UNKNOWN-FIELD", "/serve/token".to_owned())]
    );
}

#[test]
fn every_refusal_of_the_file_names_it() {
    for text in [
        "- a list\n",
        "api_version: clyote/v1\nkind: other\nsurprise: 1\n",
    ] {
        let failure = parse(text).unwrap_err();
        for error in &failure.0 {
            assert!(
                error.message.starts_with("/work/settings.yaml: "),
                "{}",
                error.message
            );
        }
    }
}

#[test]
fn update_check_is_true_or_false() {
    assert_eq!(parse(HEAD).unwrap().update_check(), None);
    let settings = parse(&format!("{HEAD}update_check: false\n")).unwrap();
    assert_eq!(settings.update_check(), Some(false));
    let settings = parse(&format!("{HEAD}update_check: true\n")).unwrap();
    assert_eq!(settings.update_check(), Some(true));
    assert_eq!(
        codes(&format!("{HEAD}update_check: sometimes\n")),
        [("CLY-SETTINGS-INVALID", "/update_check".to_owned())]
    );
}

#[test]
fn sample_takes_a_folder_of_this_machine_and_a_number_of_days() {
    let block = |lines: &str| format!("{HEAD}sample:\n{lines}");
    for lines in [
        "  path: .clyote/samples\n",
        "  path: /var/tmp/samples\n",
        "  keep_days: 1\n",
        "  keep_days: 90\n",
    ] {
        assert!(parse(&block(lines)).is_ok(), "{lines}");
    }
    let set = parse(&block("  path: rows\n  keep_days: 3\n")).unwrap();
    assert_eq!(set.sample_path(), Some(Path::new("rows")));
    assert_eq!(set.sample_keep_days(), Some(3));
    let unset = parse(HEAD).unwrap();
    assert_eq!(
        (unset.sample_path(), unset.sample_keep_days()),
        (None, None)
    );
    for (lines, path) in [
        ("  path: gs://bucket/samples\n", "/sample/path"),
        ("  path: https://host.invalid/samples\n", "/sample/path"),
        ("  path: ../samples\n", "/sample/path"),
        ("  path: rows/../../samples\n", "/sample/path"),
        ("  path: \"\"\n", "/sample/path"),
        ("  keep_days: 0\n", "/sample/keep_days"),
        ("  keep_days: 91\n", "/sample/keep_days"),
        ("  keep_days: 1.5\n", "/sample/keep_days"),
    ] {
        assert_eq!(
            codes(&block(lines)),
            [("CLY-SETTINGS-INVALID", path.to_owned())],
            "{lines}"
        );
    }
}
