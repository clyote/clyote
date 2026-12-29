//! `clyote ops clean` refusals, pinned by exit code and exact output. The bounds, input and
//! destination refusals keep the bytes that the `clyote` matrix pinned before `gc` moved here,
//! except that a `--json` refusal now also writes the diagnostic with its code on stderr, as the
//! other commands do. Each refusal stops before it touches storage, so a mistyped flag can neither
//! run unbounded nor start a scan.
use std::process::{Command, Output};

fn gc_json(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
        .args(["clean", "--plan"])
        .args(args)
        .arg("--json")
        .output()
        .expect("run clyote ops clean")
}

#[test]
fn gc_bounds_outside_their_ranges_are_refused() {
    for args in [
        ["--max-objects", "0"],
        ["--max-objects", "5000001"],
        ["--timeout-seconds", "0"],
        ["--timeout-seconds", "86401"],
        ["--min-age-hours", "0"],
    ] {
        let output = gc_json(&["--pipeline", "missing.yaml", args[0], args[1]]);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "{\"code\":\"gc_scope_invalid\",\"hint\":\"Specify a valid pipeline and control store scope.\"}\n",
            "{args:?}"
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            "Garbage collection failed: gc_scope_invalid\n",
            "{args:?}"
        );
    }
}

/// The `gc` rows of the `clyote` exit code matrix, each in a fresh directory that holds none of
/// the named inputs.
/// The refusals of the `clyote` exit code matrix, each in a fresh directory that holds none of
/// the named inputs.
#[cfg(feature = "gcs")]
#[test]
fn gc_refusals_match_the_clyote_matrix_rows() {
    const SCOPE: &str = "{\"code\":\"gc_scope_invalid\",\"hint\":\"Specify a valid pipeline and control store scope.\"}\n";
    const INVALID: &str = "{\"code\":\"CLY-CONFIGURATION-INVALID\",\"hint\":\"Run clyote validate against the same pipeline and fix the diagnostics.\"}\n";
    const NEEDS: &str = "error: `clyote ops clean pipeline` needs a pipeline: name one, or give its file.\n\nRun 'clyote ops clean pipeline --help' for its arguments.\n";
    let rows: [(&[&str], i32, &str, &str); 6] = [
        (
            &[
                "clean",
                "--pipeline",
                "missing.yaml",
                "--plan",
                "--min-age-hours",
                "0",
                "--json",
            ],
            2,
            SCOPE,
            "Garbage collection failed: gc_scope_invalid\n",
        ),
        (
            &["clean", "--pipeline", "missing.yaml", "--plan", "--json"],
            2,
            INVALID,
            "Garbage collection failed: CLY-CONFIGURATION-INVALID\n",
        ),
        (
            &["clean", "--pipeline", "missing.yaml", "--yes"],
            2,
            "",
            "Garbage collection failed: CLY-CONFIGURATION-INVALID\n",
        ),
        (&["clean", "--json"], 64, "", NEEDS),
        (&["clean"], 64, "", NEEDS),
        (
            &["clean", "--pipeline", "missing.yaml"],
            64,
            "",
            "error: `clyote ops clean` asks first, and there is no terminal to ask at: pass --yes, or --plan to see what it would do.\n",
        ),
    ];
    for (index, (args, code, stdout, stderr)) in rows.iter().enumerate() {
        let dir = std::env::temp_dir().join(format!(
            "clyote-ops-clean-matrix-{}-{index}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
            .args(*args)
            .current_dir(&dir)
            .env("CLYOTE_CONFIG_DIR", &dir)
            .stdin(std::process::Stdio::null())
            .output()
            .expect("run clyote ops");
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(output.status.code(), Some(*code), "{args:?}");
        assert_eq!(String::from_utf8_lossy(&output.stdout), *stdout, "{args:?}");
        assert_eq!(String::from_utf8_lossy(&output.stderr), *stderr, "{args:?}");
    }
}

#[cfg(feature = "gcs")]
#[test]
fn gc_without_a_readable_pipeline_is_refused_before_storage() {
    let cases: [&[&str]; 2] = [
        &["--pipeline", "missing-gc-pipeline.yaml"],
        &["--files", "--pipeline", "missing-gc-pipeline.yaml"],
    ];
    for args in cases {
        let output = gc_json(args);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "{\"code\":\"CLY-CONFIGURATION-INVALID\",\"hint\":\"Run clyote validate against the same pipeline and fix the diagnostics.\"}\n",
            "{args:?}"
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            "Garbage collection failed: CLY-CONFIGURATION-INVALID\n",
            "{args:?}"
        );
    }
}

#[cfg(all(feature = "gcs", feature = "duckdb"))]
#[test]
fn gc_refuses_a_non_gcs_destination_before_storage() {
    let source = r#"api_version: clyote/v1
kind: manifest
id: local-test
version: 0.1.0
base_url: https://example.invalid/
auth:
  type: none
streams:
  - name: items
    path: items
    method: GET
    records_path: []
    schema: { type: object }
"#;
    let pipeline = "api_version: clyote/v1\nkind: pipeline\nid: local-test\nsource:\n  manifest: local-test\ndestination:\n  manifest: duckdb\n  config:\n    path: gc-refusal.duckdb\nstreams:\n  - name: items\n    sync_mode: full_refresh\noutput:\n  table_prefix: clyote\n  write_mode: overwrite\n  schema: {type: object, additionalProperties: true}\n";
    let dir = std::env::temp_dir().join(format!("clyote-ops-gc-not-gcs-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    std::fs::create_dir_all(dir.join("manifests/local-test")).unwrap();
    std::fs::write(dir.join("manifests/local-test/manifest.yaml"), source).unwrap();
    std::fs::write(dir.join("pipelines/pipeline.yaml"), pipeline).unwrap();
    let mut outputs = Vec::new();
    for json in [true, false] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-ops"));
        command
            .current_dir(&dir)
            .args(["clean", "--plan", "--pipeline", "pipelines/pipeline.yaml"])
            .stdin(std::process::Stdio::null());
        if json {
            command.arg("--json");
        }
        outputs.push(command.output().expect("run clyote ops clean"));
    }
    // Only the two folders of the bundle written above: no database file and no sidecar.
    let mut entries: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    entries.sort();
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(
        entries,
        ["manifests", "pipelines"],
        "a refused clean must not create a database or sidecar"
    );
    let json_output = &outputs[0];
    assert_eq!(json_output.status.code(), Some(2));
    assert_eq!(
        String::from_utf8_lossy(&json_output.stdout),
        "{\"code\":\"CLY-DESTINATION-OPERATION-UNSUPPORTED\",\"destination_type\":\"duckdb\",\"hint\":\"Select a pipeline whose destination type supports the command; the output names the refused type.\"}\n"
    );
    assert_eq!(
        String::from_utf8_lossy(&json_output.stderr),
        "Operation refused for destination type duckdb: CLY-DESTINATION-OPERATION-UNSUPPORTED\n"
    );
    let text_output = &outputs[1];
    assert_eq!(text_output.status.code(), Some(2));
    assert!(text_output.stdout.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&text_output.stderr),
        "Operation refused for destination type duckdb: CLY-DESTINATION-OPERATION-UNSUPPORTED\n"
    );
}

#[cfg(not(feature = "gcs"))]
#[test]
fn valid_gc_bounds_without_cloud_support_are_refused_before_reading_configuration() {
    let output = gc_json(&[
        "--max-objects",
        "1",
        "--timeout-seconds",
        "1",
        "--min-age-hours",
        "1",
        "--pipeline",
        "missing-gc-pipeline-must-not-be-read.yaml",
    ]);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "{\"code\":\"CLY-COMMAND-NOT-COMPILED\",\"hint\":\"Use a clyote ops build with the feature that provides the command enabled.\"}\n"
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "Garbage collection failed: CLY-COMMAND-NOT-COMPILED\n"
    );
}
