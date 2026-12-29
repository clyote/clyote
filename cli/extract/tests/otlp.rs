#![cfg(all(feature = "otel-otlp", feature = "http", feature = "localfs"))]
#[path = "../../../dev/test-fixtures/src/otlp.rs"]
mod otlp;
#[path = "support/registry.rs"]
mod registry;
#[path = "audit_regression/source.rs"]
mod source;

use std::{path::PathBuf, process::Command};

struct Project(PathBuf);

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn exercise(receiver: Option<&otlp::Receiver>) {
    let source = source::MockSource::start();
    let authority = format!("127.0.0.1:{}", source.port());
    let directory = Project(std::env::temp_dir().join(format!(
        "clyote-otlp-{}-{}",
        std::process::id(),
        receiver.is_some()
    )));
    let fixture =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/audit-battery/native");
    for path in [
        "pipelines/pipeline.yaml",
        "manifests/fase1-items/manifest.yaml",
    ] {
        let mut text = std::fs::read_to_string(fixture.join(path))
            .unwrap()
            .replace("127.0.0.1:18081", &authority);
        if path.starts_with("pipelines/") {
            // A freshness check over the records' timestamp field: its newest value is a record
            // value that must stay out of the collector's logs.
            text = text.replacen(
                "    sync_mode: incremental\n",
                "    sync_mode: incremental\n    quality:\n      freshness:\n        field: updated_at\n        max_age: P3660D\n",
                1,
            );
            text = text.replacen(
                "streams:\n",
                "destination:\n  manifest: local\n  config:\n    path: data\n    format: parquet\nstreams:\n",
                1,
            );
        }
        let target = directory.0.join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, text).unwrap();
    }
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
    otlp::clean_environment(&mut command);
    command
        .current_dir(&directory.0)
        .args(["run", "--pipeline", "pipelines/pipeline.yaml"]);
    let output = if let Some(receiver) = receiver {
        command.env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint());
        otlp::run(&mut command, b"")
    } else {
        command.env("NO_PROXY", &authority);
        otlp::without_endpoint(&mut command, b"")
    };
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!String::from_utf8_lossy(&output.stderr).contains("clyote_telemetry_"));
}

#[test]
fn configured_receiver_gets_all_three_signals() {
    let receiver = otlp::Receiver::start();
    exercise(Some(&receiver));
    receiver.assert_signals("clyote", "clyote.run");
    let logs = receiver.log_text();
    // The quality event is exported, without the newest timestamp the mock source served.
    assert!(logs.contains("clyote_quality_checks"), "{logs}");
    assert!(!logs.contains("2026-01-26"), "{logs}");
}

#[test]
fn no_endpoint_starts_no_export() {
    exercise(None);
}

/// One `clyote` command with the receiver as its endpoint, in an empty folder.
fn run_command(receiver: &otlp::Receiver, name: &str, args: &[&str]) -> std::process::Output {
    let directory =
        Project(std::env::temp_dir().join(format!("clyote-otlp-{name}-{}", std::process::id())));
    std::fs::create_dir_all(&directory.0).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
    otlp::clean_environment(&mut command);
    command
        .current_dir(&directory.0)
        .args(args)
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint())
        // `list manifests` reads the registry: the one of this machine.
        .env(registry::VARIABLE, registry::url());
    otlp::run(&mut command, b"")
}

#[test]
fn a_failing_validate_exports_its_span_count_start_failure_and_event() {
    let receiver = otlp::Receiver::start();
    let output = run_command(
        &receiver,
        "validate",
        &["validate", "--pipeline", "missing.yaml"],
    );
    assert_eq!(
        output.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        receiver
            .span_names("clyote")
            .contains(&"clyote.validate".to_owned())
    );
    let counted =
        |label: (&str, &str)| receiver.metric_total("clyote", "clyote.commands", Some(label));
    assert_eq!(counted(("operation", "clyote.validate")), 1);
    assert_eq!(counted(("code", "not_started")), 1);
    assert_eq!(counted(("outcome", "failed")), 1);
    assert_eq!(
        receiver.metric_total(
            "clyote",
            "clyote.start_failures",
            Some(("class", "validation"))
        ),
        1
    );
    let finished = receiver
        .log_events()
        .into_iter()
        .find(|event| event["operation"] == "clyote.validate")
        .expect("the finish event reached the collector");
    assert_eq!(finished["outcome"], "failed");
    assert_eq!(finished["code"], "not_started");
}

#[test]
fn a_succeeding_command_exports_one_count_and_no_start_failure() {
    let receiver = otlp::Receiver::start();
    let output = run_command(
        &receiver,
        "source-list",
        &["list", "manifests", "--dir", "."],
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        receiver
            .span_names("clyote")
            .contains(&"clyote.list.manifests".to_owned())
    );
    assert_eq!(
        receiver.metric_total(
            "clyote",
            "clyote.commands",
            Some(("operation", "clyote.list.manifests"))
        ),
        1
    );
    assert_eq!(
        receiver.metric_total("clyote", "clyote.commands", Some(("outcome", "failed"))),
        0
    );
    assert_eq!(
        receiver.metric_total("clyote", "clyote.start_failures", None),
        0
    );
}

/// One command of `clyote` against the loopback source, in a folder that holds the battery's
/// pipeline and manifest, with the receiver as its endpoint.
fn run_source_command(name: &str, args: &[&str]) -> (otlp::Receiver, std::process::Output) {
    let receiver = otlp::Receiver::start();
    let source = source::MockSource::start();
    let authority = format!("127.0.0.1:{}", source.port());
    let directory =
        Project(std::env::temp_dir().join(format!("clyote-otlp-{name}-{}", std::process::id())));
    let fixture =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/audit-battery/native");
    for path in [
        "pipelines/pipeline.yaml",
        "manifests/fase1-items/manifest.yaml",
    ] {
        let text = std::fs::read_to_string(fixture.join(path))
            .unwrap()
            .replace("127.0.0.1:18081", &authority);
        let target = directory.0.join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, text).unwrap();
    }
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
    otlp::clean_environment(&mut command);
    command
        .current_dir(&directory.0)
        .args(args)
        .args(["--pipeline", "pipelines/pipeline.yaml"])
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint());
    let output = otlp::run(&mut command, b"");
    (receiver, output)
}

#[test]
fn the_commands_that_read_a_source_export_its_request_metrics() {
    for (name, args, operation) in [
        ("sample", &["sample"][..], "clyote.sample"),
        // The form that is taught sends what the former one sends.
        (
            "run-sample",
            &["run", "pipeline", "--sample"],
            "clyote.sample",
        ),
        ("check", &["check"][..], "clyote.check"),
        ("sample-all", &["sample", "--all"][..], "clyote.sample"),
    ] {
        let (receiver, output) = run_source_command(name, args);
        assert!(
            output.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let requests = receiver.metric_total("clyote", "clyote.http.requests", None);
        assert!(
            requests >= 1,
            "{name} exported no clyote.http.requests; metrics: {:?}",
            receiver.metric_names("clyote")
        );
        assert_eq!(
            receiver.metric_total(
                "clyote",
                "clyote.http.requests",
                Some(("pipeline_id", "fase1-native"))
            ),
            requests,
            "{name}: every request series carries the pipeline"
        );
        assert!(
            receiver
                .span_names("clyote")
                .contains(&operation.to_owned()),
            "{name}: {:?}",
            receiver.span_names("clyote")
        );
        assert!(
            receiver
                .log_events()
                .iter()
                .any(|event| event["operation"] == operation),
            "{name}: the finish event reached the collector"
        );
        // The command is still counted once: the observer adds series, not a second count.
        assert_eq!(
            receiver.metric_total("clyote", "clyote.commands", Some(("operation", operation))),
            1,
            "{name}"
        );
        assert_eq!(
            receiver.metric_total("clyote", "clyote.commands", None),
            1,
            "{name}"
        );
    }
}

#[test]
fn discover_is_one_span_and_one_count_whatever_it_requests() {
    let (receiver, _output) = run_source_command("discover", &["list", "streams"]);
    assert!(
        receiver
            .span_names("clyote")
            .contains(&"clyote.list.streams".to_owned())
    );
    assert_eq!(receiver.metric_total("clyote", "clyote.commands", None), 1);
}
