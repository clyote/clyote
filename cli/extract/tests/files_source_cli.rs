#![cfg(all(feature = "files", feature = "localfs"))]
//! End-to-end `clyote` CLI proof of the multi-format `files` source (`kind: files`):
//! `validate`, `list streams`, `sample --all`, and `run` over local `file:///` CSV, JSONL, and Microsoft
//! Excel (`.xlsx`) files into a `local` destination.

use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::Value;

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-files-cli-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, rel: &str, bytes: &[u8]) -> PathBuf {
        let path = self.0.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, bytes).unwrap();
        path
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn run_cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(args)
        .output()
        .expect("clyote binary")
}

/// Minimal valid OOXML `.xlsx` archive built with stored (uncompressed) ZIP entries so this
/// integration test adds zero extra dev-dependencies to `clyote`.
fn minimal_xlsx() -> Vec<u8> {
    let entries: &[(&str, &[u8])] = &[
        (
            "xl/workbook.xml",
            br#"<?xml version="1.0" encoding="UTF-8"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
          xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets><sheet name="Sales" sheetId="1" r:id="rId1"/></sheets>
</workbook>"#,
        ),
        (
            "xl/_rels/workbook.xml.rels",
            br#"<?xml version="1.0" encoding="UTF-8"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
</Relationships>"#,
        ),
        (
            "xl/worksheets/sheet1.xml",
            br#"<?xml version="1.0" encoding="UTF-8"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>
    <row r="1">
      <c r="A1" t="inlineStr"><is><t>id</t></is></c>
      <c r="B1" t="inlineStr"><is><t>region</t></is></c>
      <c r="C1" t="inlineStr"><is><t>amount</t></is></c>
    </row>
    <row r="2">
      <c r="A2"><v>1</v></c>
      <c r="B2" t="inlineStr"><is><t>BR</t></is></c>
      <c r="C2"><v>250</v></c>
    </row>
    <row r="3">
      <c r="A3"><v>2</v></c>
      <c r="B3" t="inlineStr"><is><t>US</t></is></c>
      <c r="C3"><v>400</v></c>
    </row>
  </sheetData>
</worksheet>"#,
        ),
    ];
    build_stored_zip(entries)
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFF_u32;
    for &b in bytes {
        crc ^= u32::from(b);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

fn build_stored_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut central = Vec::new();
    for &(name, data) in entries {
        let offset = out.len() as u32;
        let name_bytes = name.as_bytes();
        let crc = crc32(data);
        let len = data.len() as u32;

        // Local file header
        out.write_all(&0x0403_4B50_u32.to_le_bytes()).unwrap();
        out.write_all(&20_u16.to_le_bytes()).unwrap();
        out.write_all(&0_u16.to_le_bytes()).unwrap();
        out.write_all(&0_u16.to_le_bytes()).unwrap(); // stored
        out.write_all(&0_u16.to_le_bytes()).unwrap();
        out.write_all(&0_u16.to_le_bytes()).unwrap();
        out.write_all(&crc.to_le_bytes()).unwrap();
        out.write_all(&len.to_le_bytes()).unwrap();
        out.write_all(&len.to_le_bytes()).unwrap();
        out.write_all(&(name_bytes.len() as u16).to_le_bytes())
            .unwrap();
        out.write_all(&0_u16.to_le_bytes()).unwrap();
        out.write_all(name_bytes).unwrap();
        out.write_all(data).unwrap();

        // Central directory header
        central.write_all(&0x0201_4B50_u32.to_le_bytes()).unwrap();
        central.write_all(&20_u16.to_le_bytes()).unwrap();
        central.write_all(&20_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&crc.to_le_bytes()).unwrap();
        central.write_all(&len.to_le_bytes()).unwrap();
        central.write_all(&len.to_le_bytes()).unwrap();
        central
            .write_all(&(name_bytes.len() as u16).to_le_bytes())
            .unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u32.to_le_bytes()).unwrap();
        central.write_all(&offset.to_le_bytes()).unwrap();
        central.write_all(name_bytes).unwrap();
    }
    let cd_offset = out.len() as u32;
    let cd_len = central.len() as u32;
    out.write_all(&central).unwrap();

    // End of central directory record
    out.write_all(&0x0605_4B50_u32.to_le_bytes()).unwrap();
    out.write_all(&0_u16.to_le_bytes()).unwrap();
    out.write_all(&0_u16.to_le_bytes()).unwrap();
    out.write_all(&(entries.len() as u16).to_le_bytes())
        .unwrap();
    out.write_all(&(entries.len() as u16).to_le_bytes())
        .unwrap();
    out.write_all(&cd_len.to_le_bytes()).unwrap();
    out.write_all(&cd_offset.to_le_bytes()).unwrap();
    out.write_all(&0_u16.to_le_bytes()).unwrap();
    out
}

#[test]
fn cli_validates_discovers_reads_and_runs_local_csv_and_xlsx() {
    let ws = Workspace::new("csv-xlsx");
    let csv_dir = ws.0.join("inbox_csv");
    ws.write("inbox_csv/users.csv", b"id,name\n1,Alice\n2,Bob\n");
    let xlsx_dir = ws.0.join("inbox_xlsx");
    ws.write("inbox_xlsx/sales.xlsx", &minimal_xlsx());
    let out_dir = ws.0.join("out_local");

    let _csv_source = ws.write(
        "manifests/csv-inbox/manifest.yaml",
        format!(
            "api_version: clyote/v1\nkind: files\nformat: csv\nstreams:\n  - name: users\n    path: file://{}/\n    columns:\n      - name: id\n        type: integer\n      - name: name\n        type: string\n",
            csv_dir.display()
        )
        .as_bytes(),
    );
    let _xlsx_source = ws.write(
        "manifests/xlsx-inbox/manifest.yaml",
        format!(
            "api_version: clyote/v1\nkind: files\nformat: xlsx\nsheet: Sales\nstreams:\n  - name: sales\n    path: file://{}/\n",
            xlsx_dir.display()
        )
        .as_bytes(),
    );
    let csv_conn = ws.write(
        "pipelines/csv.yaml",
        format!(
            "api_version: clyote/v1\nkind: pipeline\nid: local-csv\nsource:\n  manifest: csv-inbox\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\nstreams:\n  - name: users\n    sync_mode: incremental\noutput:\n  prefix: csv\n  write_mode: append\n",
            out_dir.display()
        )
        .as_bytes(),
    );
    let xlsx_conn = ws.write(
        "pipelines/xlsx.yaml",
        format!(
            "api_version: clyote/v1\nkind: pipeline\nid: local-xlsx\nsource:\n  manifest: xlsx-inbox\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\nstreams:\n  - name: sales\n    sync_mode: incremental\noutput:\n  prefix: xlsx\n  write_mode: append\n  schema:\n    type: object\n    properties:\n      id: {{ type: integer }}\n      region: {{ type: string }}\n      amount: {{ type: integer }}\n",
            out_dir.display()
        )
        .as_bytes(),
    );

    // 1. Validate both pipelines
    for conn in [&csv_conn, &xlsx_conn] {
        let out = run_cli(&["validate", "--pipeline", conn.to_str().unwrap()]);
        assert!(out.status.success(), "validate failed: {}", rendered(&out));
    }

    // 2. Discover Excel .xlsx schema
    let out = run_cli(&[
        "list",
        "streams",
        "--pipeline",
        xlsx_conn.to_str().unwrap(),
        "--json",
    ]);
    assert!(out.status.success(), "discover failed: {}", rendered(&out));
    let discovered: Value = serde_json::from_slice(&out.stdout).expect("discover json");
    let text = discovered.to_string();
    assert!(text.contains("sales"), "missing sales stream: {text}");
    assert!(text.contains("region"), "missing region column: {text}");

    // 3. Read Excel .xlsx records to stdout
    let out = run_cli(&["sample", "--all", "--pipeline", xlsx_conn.to_str().unwrap()]);
    assert!(out.status.success(), "read failed: {}", rendered(&out));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("\"region\":\"BR\""),
        "missing BR row: {stdout}"
    );
    assert!(
        stdout.contains("\"amount\":400"),
        "missing 400 row: {stdout}"
    );

    // 4. Full run for CSV into local destination
    let out = run_cli(&[
        "run",
        "--pipeline",
        csv_conn.to_str().unwrap(),
        "--idempotency-key",
        "csv-run-1",
    ]);
    assert!(out.status.success(), "csv run failed: {}", rendered(&out));

    // 5. Full run for Excel .xlsx into local destination
    let out = run_cli(&[
        "run",
        "--pipeline",
        xlsx_conn.to_str().unwrap(),
        "--idempotency-key",
        "xlsx-run-1",
    ]);
    assert!(out.status.success(), "xlsx run failed: {}", rendered(&out));
}

/// A source that delivers its rows directly is mapped to the output's columns on the way to the
/// files, so what is written as null there is counted by field and reported.
#[test]
fn a_value_the_column_cannot_hold_is_counted_and_reported() {
    let ws = Workspace::new("nulled");
    ws.write(
        "inbox/items.jsonl",
        b"{\"id\":1,\"amount\":\"many\",\"day\":\"yesterday\"}\n{\"id\":2,\"amount\":\"few\",\"day\":\"2026-01-02\"}\n{\"id\":3,\"amount\":null,\"day\":\"2026-01-03\"}\n",
    );
    ws.write(
        "manifests/inbox/manifest.yaml",
        format!(
            "api_version: clyote/v1
kind: files
format: jsonl
streams:
  - name: items
    path: file://{}/
",
            ws.0.join("inbox").display()
        )
        .as_bytes(),
    );
    let pipeline = ws.write(
        "pipelines/items.yaml",
        format!(
            "api_version: clyote/v1
kind: pipeline
id: local-items
source:
  manifest: inbox
destination:
  manifest: local
  config:
    path: {}
    format: jsonl
streams:
  - name: items
    sync_mode: incremental
output:
  write_mode: append
  schema:
    type: object
    properties:
      id:
        type: integer
      amount:
        type: integer
      day:
        type: string
        format: date
",
            ws.0.join("out").display()
        )
        .as_bytes(),
    );
    let out = run_cli(&[
        "run",
        "--json",
        "--pipeline",
        pipeline.to_str().unwrap(),
        "--idempotency-key",
        "nulled-1",
    ]);
    assert!(out.status.success(), "run failed: {}", rendered(&out));
    let result: Value = String::from_utf8_lossy(&out.stdout)
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str(line).ok())
        .unwrap_or_else(|| panic!("no JSON result: {}", rendered(&out)));
    let validation = &result["schema_validation"][r#"[null,"items"]"#];
    assert_eq!(validation["examined"], 0, "{result}");
    assert_eq!(validation["rows_with_nulled_values"], 2, "{result}");
    assert_eq!(
        validation["nulled_by_field"],
        serde_json::json!({"amount": 2, "day": 1}),
        "{result}"
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("clyote_schema_validation"),
        "{}",
        rendered(&out)
    );

    // Why, and in which rows. The null the source holds in row 3 is not a replaced value.
    let stream = &result["null_values"][r#"[null,"items"]"#];
    assert_eq!(stream["rows"], 2, "{result}");
    assert_eq!(
        stream["null_in_source"],
        serde_json::json!({"amount": 1}),
        "{result}"
    );
    let fields = stream["fields"].as_array().expect("fields");
    assert_eq!(fields.len(), 2, "{result}");
    assert_eq!(fields[0]["field"], "amount");
    assert_eq!(fields[0]["reason"], "type_mismatch");
    assert_eq!(fields[0]["count"], 2);
    assert_eq!(fields[1]["field"], "day");
    assert_eq!(fields[1]["reason"], "invalid_date");
    // The ids are the ones of the committed rows, and the command reads them.
    let ids = fields[0]["raw_ids"].as_array().expect("ids");
    assert_eq!(ids.len(), 2, "{result}");
    let committed = committed_text(&ws.0.join("out"));
    for id in ids {
        let id = id.as_str().unwrap();
        assert!(committed.contains(id), "{id} is in no committed file");
        let command = fields[0]["find_rows"].as_str().expect("command");
        assert!(
            command.contains("SELECT * FROM raw.items WHERE _clyote_raw_id IN (")
                && command.contains(id),
            "{command}"
        );
    }

    // The record kept beside the run says the same, to a person too.
    let run_id = result["run_id"].as_str().expect("run id");
    let shown = run_cli(&[
        "show",
        "run",
        run_id,
        "--pipeline",
        pipeline.to_str().unwrap(),
        "--json",
    ]);
    let shown: Value = serde_json::from_slice(&shown.stdout)
        .unwrap_or_else(|_| panic!("no status: {}", rendered(&shown)));
    assert_eq!(shown["null_values"], result["null_values"], "{shown}");
    let status = run_cli(&["status", "--pipeline", pipeline.to_str().unwrap(), "--json"]);
    let status: Value = serde_json::from_slice(&status.stdout)
        .unwrap_or_else(|_| panic!("no status: {}", rendered(&status)));
    assert_eq!(
        status["runs"][0]["null_values"], result["null_values"],
        "{status}"
    );

    // The summary a person reads says one line for each field, with the command.
    ws.write(
        "inbox/more.jsonl",
        b"{\"id\":4,\"amount\":\"some\",\"day\":\"2026-01-04\"}\n",
    );
    let out = run_cli(&[
        "run",
        "--pipeline",
        pipeline.to_str().unwrap(),
        "--idempotency-key",
        "nulled-2",
    ]);
    assert!(out.status.success(), "run failed: {}", rendered(&out));
    let summary = String::from_utf8_lossy(&out.stdout);
    assert!(
        summary.contains(
            "  amount: 1 value(s) written as null (not the declared type). Find the rows: "
        ) && summary.contains("SELECT * FROM raw.items WHERE _clyote_raw_id IN ("),
        "{}",
        rendered(&out)
    );
}

/// The text of every file under `directory`.
fn committed_text(directory: &std::path::Path) -> String {
    let mut text = String::new();
    for entry in std::fs::read_dir(directory).expect("directory").flatten() {
        let path = entry.path();
        if path.is_dir() {
            if entry.file_name() != "_clyote" {
                text.push_str(&committed_text(&path));
            }
        } else {
            text.push_str(&String::from_utf8_lossy(
                &std::fs::read(&path).expect("file"),
            ));
        }
    }
    text
}

/// A source with its own document format does not run quality checks, so a `quality` block on one
/// of its streams is refused at validation instead of being ignored.
#[test]
fn a_quality_block_on_a_files_stream_is_refused_at_validation() {
    let ws = Workspace::new("quality-refused");
    ws.write("inbox/users.csv", b"id,name\n1,Alice\n");
    ws.write(
        "manifests/csv-inbox/manifest.yaml",
        format!(
            "api_version: clyote/v1\nkind: files\nformat: csv\nstreams:\n  - name: users\n    path: file://{}/\n",
            ws.0.join("inbox").display()
        )
        .as_bytes(),
    );
    let pipeline = ws.write(
        "pipelines/csv.yaml",
        format!(
            "api_version: clyote/v1\nkind: pipeline\nid: local-csv\nsource:\n  manifest: csv-inbox\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\nstreams:\n  - name: users\n    sync_mode: incremental\n    quality:\n      min_records:\n        count: 1\noutput:\n  prefix: csv\n  write_mode: append\n",
            ws.0.join("out").display()
        )
        .as_bytes(),
    );
    let out = run_cli(&["validate", "--pipeline", pipeline.to_str().unwrap()]);
    assert!(!out.status.success(), "validate passed: {}", rendered(&out));
    assert!(
        rendered(&out).contains("CLY-QUALITY-SOURCE-UNSUPPORTED"),
        "{}",
        rendered(&out)
    );
}
