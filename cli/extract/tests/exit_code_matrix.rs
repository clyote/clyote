//! Pins the exit code and the exact stdout and stderr of every failure path that
//! stops before any network or cloud call. The rows were read from the binary
//! before `main` returned `ExitCode`; the conversion must not change one byte.
//! Rows assume the default features (`http` and `gcs`).
#![cfg(all(feature = "http", feature = "gcs"))]

#[path = "support/document_args.rs"]
mod document_args;
use std::process::{Command, Output, Stdio};

struct Row {
    args: &'static [&'static str],
    code: i32,
    stdout: &'static str,
    stderr: &'static str,
}

fn rows() -> Vec<Row> {
    let rows = vec![
        Row {
            args: &["validate"],
            code: 2,
            stdout: "",
            stderr: "CLY-VALIDATE-BUNDLE-EMPTY [pipeline] There is no pipeline and no manifest to validate here.\n  Action: Create one with clyote create pipeline or clyote create manifest, or name a file after clyote validate pipeline or clyote validate manifest.\nRun `clyote explain CLY-VALIDATE-BUNDLE-EMPTY` for what this code means.\n",
        },
        Row {
            args: &["validate", "--json"],
            code: 2,
            stdout: "",
            stderr: "[{\"code\":\"CLY-VALIDATE-BUNDLE-EMPTY\",\"document\":\"pipeline\",\"path\":\"\",\"message\":\"There is no pipeline and no manifest to validate here.\",\"hint\":\"Create one with clyote create pipeline or clyote create manifest, or name a file after clyote validate pipeline or clyote validate manifest.\"}]\n",
        },
        Row {
            args: &["validate", "--pipeline", "missing.yaml"],
            code: 2,
            stdout: "",
            stderr: "CLY-FILE-READ [pipeline] Document file could not be read.\n  Action: Check that the file exists, that the path is right and that this process may read it.\nRun `clyote explain CLY-FILE-READ` for what this code means.\n",
        },
        Row {
            args: &["validate", "--pipeline", "missing.yaml", "--json"],
            code: 2,
            stdout: "",
            stderr: "[{\"code\":\"CLY-FILE-READ\",\"document\":\"pipeline\",\"path\":\"\",\"message\":\"Document file could not be read.\",\"hint\":\"Check that the file exists, that the path is right and that this process may read it.\"}]\n",
        },
        Row {
            args: &["manifest", "config-schema", "--source", "missing.yaml"],
            code: 64,
            stdout: "",
            stderr: "error: `manifest config-schema` is now `show manifest`\n\nRun 'clyote help show manifest' for its arguments.\n",
        },
        Row {
            args: &["list", "streams", "--pipeline", "missing.yaml"],
            code: 2,
            stdout: "",
            stderr: "CLY-FILE-READ [pipeline] Document file could not be read.\n  Action: Check that the file exists, that the path is right and that this process may read it.\nRun `clyote explain CLY-FILE-READ` for what this code means.\n",
        },
        Row {
            args: &["sample", "--pipeline", "missing.yaml", "--json"],
            code: 2,
            stdout: "",
            stderr: "[{\"code\":\"CLY-FILE-READ\",\"document\":\"pipeline\",\"path\":\"\",\"message\":\"Document file could not be read.\",\"hint\":\"Check that the file exists, that the path is right and that this process may read it.\"}]\n",
        },
        Row {
            args: &["check", "--pipeline", "missing.yaml", "--json"],
            code: 2,
            stdout: "",
            stderr: "[{\"code\":\"CLY-FILE-READ\",\"document\":\"pipeline\",\"path\":\"\",\"message\":\"Document file could not be read.\",\"hint\":\"Check that the file exists, that the path is right and that this process may read it.\"}]\n",
        },
        Row {
            args: &["sample", "--all", "--pipeline", "missing.yaml"],
            code: 2,
            stdout: "",
            stderr: "CLY-FILE-READ [pipeline] Document file could not be read.\n  Action: Check that the file exists, that the path is right and that this process may read it.\nRun `clyote explain CLY-FILE-READ` for what this code means.\n",
        },
        Row {
            args: &[
                "sample",
                "--all",
                "--pipeline",
                "missing.yaml",
                "--state",
                "missing.json",
            ],
            code: 2,
            stdout: "",
            stderr: "Unable to read read-state file.\n",
        },
        Row {
            args: &["reset", "state", "--pipeline", "c.yaml", "--stream", "s"],
            code: 64,
            stdout: "",
            stderr: "error: `clyote reset state` asks first, and there is no terminal to ask at: pass --yes, or --plan to see what it would do. (CLY-STATE-RESET-CONFIRMATION-REQUIRED)\n",
        },
        Row {
            args: &["show", "run", "r", "--pipeline", "c.yaml"],
            code: 2,
            stdout: "",
            stderr: "Status unavailable: CLY-STATUS-RUN-ID-INVALID: `r` is not a run ID. \
                     `clyote list runs c.yaml` lists them.\n",
        },
        Row {
            args: &["show", "run", "r", "--pipeline", "c.yaml", "--json"],
            code: 2,
            stdout: "{\"code\":\"CLY-STATUS-RUN-ID-INVALID\",\"hint\":\"Pass the id as run prints it: `clyote show run RUN_ID --pipeline FILE`. `clyote list runs` lists the ids.\"}\n",
            stderr: "Status unavailable: CLY-STATUS-RUN-ID-INVALID\n",
        },
        Row {
            args: &["gc", "--min-age-hours", "0", "--json"],
            code: 64,
            stdout: "",
            stderr: "{\"error\":\"usage\",\"help\":[\"ops\",\"clean\"],\"message\":\"`gc` is now `ops clean`\"}\n",
        },
        Row {
            args: &["repartition", "apply", "--plan", "missing.json", "--json"],
            code: 64,
            stdout: "",
            stderr: "{\"error\":\"usage\",\"help\":[\"ops\",\"repartition\"],\"message\":\"`repartition apply` is now `ops repartition --from-plan`\"}\n",
        },
        Row {
            args: &[
                "attachments",
                "inventory",
                "--bucket",
                "bkt",
                "--pipeline-id",
                "c",
                "--stream",
                "s",
                "--pointer-generation",
                "1",
                "--descriptor",
                "missing.json",
                "--format",
                "parquet",
            ],
            code: 64,
            stdout: "",
            stderr: "error: `attachments` is now `ops attachments`\n\nRun 'clyote ops attachments --help' for its arguments.\n",
        },
        Row {
            args: &[
                "history",
                "audit",
                "--pipeline-id",
                "c",
                "--bucket",
                "b",
                "--json",
            ],
            code: 64,
            stdout: "",
            stderr: "{\"error\":\"usage\",\"help\":[\"ops\",\"history\"],\"message\":\"`history` is now `ops history`\"}\n",
        },
        Row {
            args: &["run"],
            code: 2,
            stdout: "",
            stderr: "CLY-CLI-PIPELINE-REQUIRED [pipeline] Name the pipeline.\n  Action: Give its name or its file after the command, as in clyote run NAME.\nRun `clyote explain CLY-CLI-PIPELINE-REQUIRED` for what this code means.\n",
        },
        Row {
            args: &["run", "--json"],
            code: 2,
            stdout: "{\"code\":\"configuration_invalid\",\"diagnostics\":[{\"code\":\"CLY-CLI-PIPELINE-REQUIRED\",\"document\":\"pipeline\",\"hint\":\"Give its name or its file after the command, as in clyote run NAME.\",\"message\":\"Name the pipeline.\",\"path\":\"\"}],\"hint\":\"Run clyote validate against the same pipeline and fix the diagnostics.\",\"retry_class\":\"input\",\"retryable\":false}\n",
            stderr: "configuration_invalid\nCLY-CLI-PIPELINE-REQUIRED [pipeline] Name the pipeline.\n  Action: Give its name or its file after the command, as in clyote run NAME.\nRun `clyote explain CLY-CLI-PIPELINE-REQUIRED` for what this code means.\n",
        },
        Row {
            args: &["serve"],
            code: 2,
            stdout: "",
            stderr: "clyote serve configuration is invalid\nCLY-CLI-PIPELINE-REQUIRED [pipeline] Name the pipeline.\n  Action: Give its name or its file after the command, as in clyote run NAME.\nRun `clyote explain CLY-CLI-PIPELINE-REQUIRED` for what this code means.\n",
        },
        Row {
            args: &["destination", "spec", "--type", "nope"],
            code: 64,
            stdout: "",
            stderr: "error: `destination spec` is now `show destination`\n\nRun 'clyote help show destination' for its arguments.\n",
        },
        Row {
            args: &["check", "--only=destination", "--pipeline", "missing.yaml"],
            code: 2,
            stdout: "",
            stderr: "CLY-FILE-READ [pipeline] Document file could not be read.\n  Action: Check that the file exists, that the path is right and that this process may read it.\nRun `clyote explain CLY-FILE-READ` for what this code means.\n",
        },
        Row {
            args: &["destination", "check", "--destination", "missing.yaml"],
            code: 64,
            stdout: "",
            stderr: "error: `destination check` is now `check`\n\nRun 'clyote help check' for its arguments.\n",
        },
        Row {
            args: &[
                "check",
                "--only=destination",
                "--pipeline",
                "missing.yaml",
                "--timeout-seconds",
                "0",
            ],
            code: 2,
            stdout: "",
            stderr: "CLY-DESTINATION-CHECK-DEADLINE\n  Action: Pass a --timeout-seconds value above zero.\nRun `clyote explain CLY-DESTINATION-CHECK-DEADLINE` for what this code means.\n",
        },
        Row {
            args: &[
                "reset",
                "state",
                "--pipeline",
                "c.yaml",
                "--stream",
                "",
                "--yes",
            ],
            code: 2,
            stdout: "",
            stderr: "State reset failed: CLY-STATE-RESET-SCOPE-INVALID\n",
        },
        Row {
            args: &["sample", "--all"],
            code: 2,
            stdout: "",
            stderr: "CLY-CLI-PIPELINE-REQUIRED [pipeline] Name the pipeline.\n  Action: Give its name or its file after the command, as in clyote run NAME.\nRun `clyote explain CLY-CLI-PIPELINE-REQUIRED` for what this code means.\n",
        },
        Row {
            args: &["list", "streams", "--pipeline", "missing.yaml", "--json"],
            code: 2,
            stdout: "",
            stderr: "{\"error\":\"CLY-FILE-READ [pipeline] Document file could not be read.\\n\"}\n",
        },
    ];
    rows
}

/// Rows that start from a valid document trio, so the run or the service gets past every
/// check before the one the row names.
struct InputRow {
    args: &'static [&'static str],
    env: &'static [(&'static str, &'static str)],
    code: i32,
    stdout: &'static str,
    stderr: &'static str,
}

const SOURCE: &str = "api_version: clyote/v1
kind: manifest
id: exit-matrix-source
version: 0.1.0
base_url: https://clyote-exit-code-test.invalid/
check: {stream_names: [items]}
streams:
  - name: items
    path: items
    records_path: []
    schema: {type: object, properties: {id: {type: integer}}}
";

const PIPELINE: &str = "id: exit-matrix\nstreams:\n  - name: items\n    sync_mode: full_refresh\n";

/// A GCS destination, so the rows need no Cargo feature beyond the default ones.
const DESTINATION: &str =
    "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema: {type: object}\n";

const TRIO: [(&str, &str); 3] = [
    ("source.yaml", SOURCE),
    ("pipeline.yaml", PIPELINE),
    ("destination.yaml", DESTINATION),
];

fn input_rows() -> Vec<InputRow> {
    vec![
        InputRow {
            args: &[
                "run",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--idempotency-key",
                "has a space",
            ],
            env: &[],
            code: 2,
            stdout: "",
            stderr: "CLY-RUN-IDEMPOTENCY-KEY-INVALID\nAction: Pass a key in that form, or leave it out to have one generated.\nRun `clyote explain CLY-RUN-IDEMPOTENCY-KEY-INVALID` for what this code means.\n",
        },
        InputRow {
            args: &[
                "run",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--idempotency-key",
                "matrix-key",
                "--max-runs",
                "0",
                "--json",
            ],
            env: &[],
            code: 2,
            stdout: "{\"code\":\"CLY-RUN-MAX-RUNS-INVALID\",\"hint\":\"Pass a --max-runs from 1 to 1000.\",\"retry_class\":\"unknown\",\"retryable\":true}\n",
            stderr: "CLY-RUN-MAX-RUNS-INVALID\nAction: Pass a --max-runs from 1 to 1000.\nRun `clyote explain CLY-RUN-MAX-RUNS-INVALID` for what this code means.\n",
        },
        InputRow {
            args: &[
                "run",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--idempotency-key",
                "matrix-key",
            ],
            // A pin that cannot match the Pipeline document's digest.
            env: &[(
                "CLYOTE_PIPELINE_CONFIG_SHA256",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            )],
            code: 2,
            stdout: "",
            stderr: "CLY-RUN-PIPELINE-CONFIG-MISMATCH\nAction: Deploy the Pipeline document the pin names, or set the pin to the SHA-256 that validate prints for the document.\nRun `clyote explain CLY-RUN-PIPELINE-CONFIG-MISMATCH` for what this code means.\n",
        },
        InputRow {
            args: &[
                "serve",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--bind",
                "256.0.0.1",
            ],
            env: &[],
            code: 2,
            stdout: "",
            stderr: "clyote serve could not bind its configured address\n",
        },
    ]
}

/// Runs one row in a fresh directory that holds none of the named inputs.
fn run(index: usize, args: &[&str]) -> Output {
    run_in(&index.to_string(), args, &[], &[])
}

/// Runs one row in a fresh directory named `name` that holds `files`, with `env` set. The
/// Pipeline pin and the source manifest variable are always unset first, so a row never
/// inherits either from the shell.
fn run_in(name: &str, args: &[&str], files: &[(&str, &str)], env: &[(&str, &str)]) -> Output {
    let dir =
        std::env::temp_dir().join(format!("clyote-exit-matrix-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    for (file, contents) in files {
        std::fs::write(dir.join(file), contents).unwrap();
    }
    let args = document_args::expand_in(
        &args
            .iter()
            .map(|argument| (*argument).to_owned())
            .collect::<Vec<_>>(),
        &dir,
    );
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(args)
        .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
        .envs(env.iter().copied())
        .current_dir(&dir)
        .stdin(Stdio::null())
        .output()
        .expect("run clyote");
    let _ = std::fs::remove_dir_all(&dir);
    output
}

/// The text `stderr` holds without the `clyote_run_start_failed` event line that follows the text
/// diagnostic of a command that could not start. The rows pin the text byte for byte; the event has
/// its own test.
fn without_start_event(stderr: &str) -> String {
    stderr
        .split_inclusive('\n')
        .filter(|line| {
            !(line.starts_with("{\"") && line.contains("\"event\":\"clyote_run_start_failed\""))
        })
        .collect()
}

/// Records each way the output of one row differs from the row's expectation.
fn compare(
    mismatches: &mut Vec<String>,
    args: &[&str],
    output: &Output,
    code: i32,
    stdout: &str,
    stderr: &str,
) {
    let actual_stdout = String::from_utf8_lossy(&output.stdout);
    let actual_stderr = without_start_event(&String::from_utf8_lossy(&output.stderr));
    if output.status.code() != Some(code) {
        mismatches.push(format!(
            "exit of {args:?}: {:?}, want {code}",
            output.status.code()
        ));
    }
    if actual_stdout != stdout {
        mismatches.push(format!(
            "stdout of {args:?}: {actual_stdout:?}, want {stdout:?}"
        ));
    }
    if actual_stderr != stderr {
        mismatches.push(format!(
            "stderr of {args:?}: {actual_stderr:?}, want {stderr:?}"
        ));
    }
}

#[test]
fn every_failure_before_cloud_access_keeps_its_exit_code_and_output() {
    let rows = rows();
    assert!(rows.len() >= 20, "the matrix must keep at least 20 rows");
    let mut mismatches = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        let output = run(index, row.args);
        compare(
            &mut mismatches,
            row.args,
            &output,
            row.code,
            row.stdout,
            row.stderr,
        );
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// Rows that read input files of their own. Each runs in a fresh directory that holds `files`.
struct FileRow {
    args: &'static [&'static str],
    files: &'static [(&'static str, &'static str)],
    code: i32,
    stdout: &'static str,
    stderr: &'static str,
}

fn file_rows() -> Vec<FileRow> {
    vec![
        FileRow {
            args: &[
                "sample",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--pages",
                "0",
            ],
            files: &TRIO,
            code: 2,
            stdout: "",
            stderr: "CLY-RUN-BUDGET\n  Action: Raise the limit the run names, such as limits.max_pages. If none is named, check limits.max_records and --memory-limit-bytes, or do less per run.\nRun `clyote explain CLY-RUN-BUDGET` for what this code means.\n",
        },
        FileRow {
            args: &[
                "sample",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--pages",
                "0",
                "--json",
            ],
            files: &TRIO,
            code: 2,
            stdout: "",
            stderr: "{\"code\":\"CLY-RUN-BUDGET\",\"hint\":\"Raise the limit the run names, such as limits.max_pages. If none is named, check limits.max_records and --memory-limit-bytes, or do less per run.\",\"message\":\"CLY-RUN-BUDGET\"}\n",
        },
    ]
}

#[test]
fn a_command_that_reads_its_own_input_files_keeps_its_exit_code_and_output() {
    let mut mismatches = Vec::new();
    for (index, row) in file_rows().iter().enumerate() {
        let output = run_in(&format!("file-{index}"), row.args, row.files, &[]);
        compare(
            &mut mismatches,
            row.args,
            &output,
            row.code,
            row.stdout,
            row.stderr,
        );
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[test]
fn a_valid_trio_that_fails_a_later_check_keeps_its_exit_code_and_output() {
    let mut mismatches = Vec::new();
    for (index, row) in input_rows().iter().enumerate() {
        let output = run_in(&format!("input-{index}"), row.args, &TRIO, row.env);
        compare(
            &mut mismatches,
            row.args,
            &output,
            row.code,
            row.stdout,
            row.stderr,
        );
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// Codes the rows print that the registry does not hold. It is empty and stays empty: a code is
/// registered before a row prints it. An entry that is registered, or that no row prints, fails
/// the test below.
const PRINTED_BUT_UNREGISTERED: &[&str] = &[];

fn code_shaped(word: &str) -> bool {
    let snake = word.contains('_')
        && word
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    let upper = word.starts_with("CLY-")
        && word
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'-');
    snake || upper
}

/// The codes one expected output prints: the value of every JSON `code` member, every `CLY-`
/// word, and the word that ends a line or is a whole line when it has the form of a code.
fn printed_codes(text: &str) -> Vec<String> {
    let mut codes = Vec::new();
    for part in text.split("\"code\":\"").skip(1) {
        codes.extend(part.split('"').next().map(str::to_owned));
    }
    for line in text.lines() {
        let words = line.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'));
        for word in words.clone().filter(|word| word.starts_with("CLY-")) {
            codes.push(word.to_owned());
        }
        if !line.starts_with(['{', '[']) {
            let mut words = words;
            codes.extend(
                words
                    .next_back()
                    .filter(|word| code_shaped(word))
                    .map(str::to_owned),
            );
        }
    }
    codes
}

/// Every code a failure path prints is one `clyote explain` knows. The rows above pin what is
/// printed; this pins that each printed code has a row in the registry.
#[test]
fn every_code_the_rows_print_is_registered() {
    let mut outputs: Vec<&str> = Vec::new();
    for row in rows() {
        outputs.extend([row.stdout, row.stderr]);
    }
    for row in input_rows() {
        outputs.extend([row.stdout, row.stderr]);
    }
    for row in file_rows() {
        outputs.extend([row.stdout, row.stderr]);
    }
    let printed: std::collections::BTreeSet<String> = outputs
        .iter()
        .flat_map(|text| printed_codes(text))
        .collect();
    assert!(
        printed.len() > 10,
        "the scan found too few codes: {printed:?}"
    );
    let unregistered: Vec<&String> = printed
        .iter()
        .filter(|code| code_shaped(code))
        .filter(|code| clyote_core::diagnostic_registry::lookup(code).is_none())
        .filter(|code| !PRINTED_BUT_UNREGISTERED.contains(&code.as_str()))
        .collect();
    assert!(
        unregistered.is_empty(),
        "codes printed but not in core/core/registry: {unregistered:?}"
    );
    let stale: Vec<&&str> = PRINTED_BUT_UNREGISTERED
        .iter()
        .filter(|code| {
            !printed.contains(**code) || clyote_core::diagnostic_registry::lookup(code).is_some()
        })
        .collect();
    assert!(
        stale.is_empty(),
        "PRINTED_BUT_UNREGISTERED is stale: {stale:?}"
    );
}
