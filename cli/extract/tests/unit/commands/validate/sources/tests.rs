use std::path::Path;

use clyote_core::settings::Settings;
use serde_json::json;

use super::read;

const SETTINGS: &str = "api_version: clyote/v1
kind: settings
control:
  type: gcs
  bucket: acme-control
notify:
  - url: env:ALERT
telemetry:
  endpoint: https://otel.example.com
enrich:
  token_limit: 1000
";

fn settings() -> Settings {
    Settings::parse(SETTINGS.as_bytes(), Path::new("/work/settings.yaml")).unwrap()
}

#[test]
fn each_value_says_the_file_or_the_environment_that_gave_it() {
    let document = json!({
        "destination": {"manifest": "gcs", "config": {}},
        "enrich": {"labelled": {}},
    });
    let report = read(&settings(), &document, "orders.yaml", |variable| {
        (variable == "OTEL_EXPORTER_OTLP_ENDPOINT").then(|| "https://other".to_owned())
    })
    .json();
    assert_eq!(report["file"], "/work/settings.yaml");
    assert_eq!(
        report["values"],
        json!({
            "control": "settings.yaml",
            "notify": "settings.yaml",
            "telemetry.endpoint": "environment",
            "enrich.token_limit": "settings.yaml",
        })
    );
    assert_eq!(report["not_applied"], json!([]));
}

#[test]
fn what_the_pipeline_says_wins_and_a_type_that_takes_no_control_says_so_once() {
    let document = json!({
        "destination": {"manifest": "gcs", "config": {"control": {"type": "gcs", "bucket": "own"}}},
        "notify": [{"url": "env:OWN"}],
        "transform": {
            "first": {"destination": {"manifest": "mysql", "config": {}}},
            "second": {"destination": {"manifest": "mysql", "config": {}}},
        },
    });
    let sources = read(&settings(), &document, "orders.yaml", |_| None);
    let report = sources.json();
    assert_eq!(
        report["values"],
        json!({
            "control": "orders.yaml",
            "notify": "orders.yaml",
            "telemetry.endpoint": "settings.yaml",
        })
    );
    let notices = report["not_applied"].as_array().unwrap();
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].as_str().unwrap().contains("a mysql destination"));
    assert!(
        sources
            .lines()
            .iter()
            .any(|line| line.starts_with("Notice: ")),
    );
}

#[test]
fn the_log_of_the_file_and_of_the_environment_is_said() {
    let settings = Settings::parse(
        b"api_version: clyote/v1\nkind: settings\nlog:\n  level: warn\n  format: json\n",
        Path::new("/work/settings.yaml"),
    )
    .unwrap();
    let report = read(&settings, &json!({}), "orders.yaml", |_| None).json();
    assert_eq!(
        report["values"],
        json!({"log.level": "settings.yaml", "log.format": "settings.yaml"})
    );
    let report = read(&settings, &json!({}), "orders.yaml", |variable| {
        (variable == "CLYOTE_QUIET").then(|| "1".to_owned())
    })
    .json();
    assert_eq!(report["values"]["log.level"], "environment");
}

#[test]
fn the_notice_days_of_the_file_are_said() {
    let settings = Settings::parse(
        b"api_version: clyote/v1\nkind: settings\nsecrets:\n  expiry_notice_days: 30\n",
        Path::new("/work/settings.yaml"),
    )
    .unwrap();
    let report = read(&settings, &json!({}), "orders.yaml", |_| None).json();
    assert_eq!(
        report["values"],
        json!({"secrets.expiry_notice_days": "settings.yaml"})
    );
}

#[test]
fn the_resources_of_the_file_and_of_the_environment_are_said() {
    let settings = Settings::parse(
        b"api_version: clyote/v1\nkind: settings\nresources:\n  instance_memory_bytes: 2147483648\n",
        Path::new("/work/settings.yaml"),
    )
    .unwrap();
    let report = read(&settings, &json!({}), "orders.yaml", |variable| {
        (variable == "CLYOTE_DEDUP_SPILL_DIR").then(|| "/mnt/spill".to_owned())
    })
    .json();
    assert_eq!(
        report["values"],
        json!({
            "resources.instance_memory_bytes": "settings.yaml",
            "resources.dedup_spill_dir": "environment",
        })
    );
}

#[test]
fn serve_of_the_file_is_said() {
    let settings = Settings::parse(
        b"api_version: clyote/v1\nkind: settings\nserve:\n  port: 9000\n",
        Path::new("/work/settings.yaml"),
    )
    .unwrap();
    let report = read(&settings, &json!({}), "orders.yaml", |_| None).json();
    assert_eq!(report["values"], json!({"serve.port": "settings.yaml"}));
}
