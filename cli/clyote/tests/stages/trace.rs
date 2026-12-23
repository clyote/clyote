//! A run and its stages as a collector receives them: one trace.

use super::Bundle;
use super::otlp::{self, Receiver};

/// The trace and the span that a scheduler hands each of its tasks.
const TRACE: u128 = 0x0af7_6519_16cd_43dd_8448_eb21_1c80_319c;
const PARENT: u64 = 0xb7ad_6b71_6920_3331;

/// The stages of the bundle's Pipeline, each with the service and the span of its run.
const STAGES: [(&str, &str); 2] = [
    ("clyote-transform", "transform.run"),
    ("clyote-enrich", "enrich.run"),
];

/// `clyote run` over the bundle's Pipeline with `more`, under [`PARENT`] when `parent` says so.
fn command(bundle: &Bundle, more: &[&str], parent: bool) -> std::process::Command {
    let mut args = vec![
        "run",
        "--idempotency-key",
        "traced",
        "--pipeline",
        "pipelines/items/pipeline.yaml",
    ];
    args.extend(more);
    let mut command = bundle.command(&args);
    otlp::clean_environment(&mut command);
    if parent {
        command.env(
            "CLYOTE_TRACEPARENT",
            format!("00-{TRACE:032x}-{PARENT:016x}-01"),
        );
    }
    command
}

/// Runs [`command`] to its end, exporting to a receiver of its own.
fn traced(bundle: &Bundle, more: &[&str], parent: bool) -> Receiver {
    let receiver = Receiver::start();
    let output = command(bundle, more, parent)
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint())
        .output()
        .expect("the binary starts");
    assert!(output.status.success(), "{output:?}");
    receiver
}

#[test]
fn the_stages_of_a_run_are_children_of_its_span() {
    let bundle = Bundle::new("trace", "SELECT id, name FROM items", "string", "");
    let receiver = traced(&bundle, &["--with-enrich"], false);
    let run = receiver.assert_signals("clyote", "clyote.run");
    assert!(run.parent_span_id.is_empty(), "{run:?}");
    for (service, name) in STAGES {
        let stage = receiver.assert_span(service, name);
        assert_eq!(stage.trace_id, run.trace_id, "{name}");
        assert_eq!(stage.parent_span_id, run.span_id, "{name}");
    }
}

#[test]
fn a_received_parent_holds_the_run_and_its_stages() {
    let bundle = Bundle::new("trace-parent", "SELECT id, name FROM items", "string", "");
    let receiver = traced(&bundle, &["--with-enrich"], true);
    let run = receiver.assert_signals("clyote", "clyote.run");
    assert_eq!(run.trace_id, TRACE.to_be_bytes(), "{run:?}");
    assert_eq!(run.parent_span_id, PARENT.to_be_bytes(), "{run:?}");
    for (service, name) in STAGES {
        let stage = receiver.assert_span(service, name);
        assert_eq!(stage.trace_id, run.trace_id, "{name}");
        assert_eq!(stage.parent_span_id, run.span_id, "{name}");
    }
}

#[test]
fn steps_started_with_one_parent_are_one_trace() {
    let bundle = Bundle::new("trace-steps", "SELECT id, name FROM items", "string", "");
    let steps: [(&[&str], &str, &str); 3] = [
        (&["--step", "extract"], "clyote", "clyote.run"),
        (&["--step", "transform"], STAGES[0].0, STAGES[0].1),
        (
            &["--step", "enrich", "--with-enrich"],
            STAGES[1].0,
            STAGES[1].1,
        ),
    ];
    for (more, service, name) in steps {
        let receiver = traced(&bundle, more, true);
        let span = receiver.assert_span(service, name);
        assert_eq!(span.trace_id, TRACE.to_be_bytes(), "{name}");
        assert_eq!(span.parent_span_id, PARENT.to_be_bytes(), "{name}");
    }
}

#[test]
fn a_run_with_stages_and_no_endpoint_starts_no_export() {
    let bundle = Bundle::new("trace-silent", "SELECT id, name FROM items", "string", "");
    let mut run = command(&bundle, &["--with-enrich"], true);
    run.env("NO_PROXY", "127.0.0.1");
    let output = otlp::without_endpoint(&mut run, b"");
    assert!(output.status.success(), "{output:?}");
}
