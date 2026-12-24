//! No tool prints a file that is not one of the documents it knows, and none takes a `.env` file.
//!
//! This module is part of `stdio.rs`: it uses the `Session` of the stdio tests.

use serde_json::{Value, json};

use super::{Session, codes, scenario_dir, write};

/// What the files below hold, made up, and searched in every byte the server writes.
const MARKERS: &[&str] = &[
    "madeup-env-value-7f3a",
    "madeup-private-key-91bc",
    "madeup-account-mail",
    "madeup-kind-value",
    "madeup-unknown-value-55de",
];

/// The four tools that show a document, and the argument that names its file.
const SHOW: &[(&str, &str)] = &[
    ("show_pipeline", "pipeline"),
    ("show_manifest", "name"),
    ("show_destination", "name"),
    ("show_run", "run"),
];

fn work_files(name: &str) -> std::path::PathBuf {
    let dir = scenario_dir(name);
    let work = dir.join("work");
    for (file, text) in [
        (".env", "ORDERS_TOKEN=madeup-env-value-7f3a\n"),
        (".env.local", "ORDERS_TOKEN=madeup-env-value-7f3a\n"),
        (
            "service-account.json",
            "{\"type\": \"service_account\", \"private_key\": \"madeup-private-key-91bc\", \"client_email\": \"madeup-account-mail@example.invalid\"}\n",
        ),
        (
            "settings.yaml",
            "kind: madeup-kind-value\nstreams:\n  - name: madeup-unknown-value-55de\n",
        ),
    ] {
        write(&work, file, text);
    }
    dir
}

#[track_caller]
fn assert_nothing_shown(session: Session) {
    let (stdout, stderr) = session.finish();
    for marker in MARKERS {
        for bytes in [&stdout, &stderr] {
            assert!(
                !String::from_utf8_lossy(bytes).contains(marker),
                "{marker} was written by the server"
            );
        }
    }
}

#[track_caller]
fn assert_refused(result: &Value, code: &str, case: &str) {
    assert_eq!(result["isError"], true, "{case}: {result}");
    assert!(
        codes(result).iter().any(|found| found == code),
        "{case}: {result}"
    );
}

#[test]
fn a_show_tool_prints_no_byte_of_a_file_it_does_not_know() {
    let dir = work_files("show-unknown");
    let mut session = Session::start(&dir, &[], &[]);
    for &(tool, argument) in SHOW {
        for file in ["service-account.json", "settings.yaml"] {
            let result = session.call(tool, json!({argument: file}));
            assert_refused(
                &result,
                "CLY-INSPECT-DOCUMENT-UNKNOWN",
                &format!("{tool} {file}"),
            );
        }
        for file in [".env", "./.env", ".env.local"] {
            let result = session.call(tool, json!({argument: file}));
            assert_refused(
                &result,
                "CLY-MCP-ARGUMENT-INVALID",
                &format!("{tool} {file}"),
            );
        }
    }
    assert_nothing_shown(session);
}

#[test]
fn no_tool_takes_an_env_file_by_an_argument_a_link_or_a_document() {
    let dir = work_files("env-file");
    let work = dir.join("work");
    std::os::unix::fs::symlink(".env", work.join("notes.yaml")).unwrap();
    write(
        &work,
        "grpc.yaml",
        "api_version: clyote/v1\nkind: manifest\nid: probe\nstreams:\n  - name: items\n    grpc:\n      descriptor_file: .env\n",
    );
    let mut session = Session::start(&dir, &[], &[]);
    for (tool, arguments) in [
        ("validate", json!({"manifest": ".env"})),
        ("validate", json!({"pipeline": ".env"})),
        ("validate", json!({"manifest": "grpc.yaml"})),
        ("validate", json!({"serve_project": ".env"})),
        ("sample", json!({"pipeline": ".env"})),
        ("show_manifest", json!({"name": "notes.yaml"})),
        (
            "create_manifest",
            json!({"name": "orders", "from_openapi": ".env"}),
        ),
    ] {
        let case = format!("{tool} {arguments}");
        let result = session.call(tool, arguments);
        assert_refused(&result, "CLY-MCP-ARGUMENT-INVALID", &case);
    }
    assert_nothing_shown(session);
}
