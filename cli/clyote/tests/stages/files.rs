//! A file a run reuses keeps its type, so a later enrich stage can read it: `run`, then
//! `run --with-enrich`, over a local destination and the fake model.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use serde_json::{Value, json};

use super::BINARY;
use super::fake_vertex::{FakeVertex, Reply};
use super::responder::{self, Script, generate_calls};

struct Bundle {
    dir: PathBuf,
    _source: FakeVertex,
    model: FakeVertex,
    downloads: Arc<AtomicUsize>,
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn write(dir: &Path, relative: &str, text: String) {
    let path = dir.join(relative);
    std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
    std::fs::write(path, text).expect("write");
}

impl Bundle {
    /// An API of two memos, each with an audio file, and a Pipeline that lands and transcribes
    /// them.
    fn new(name: &str) -> Self {
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("stages-files-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let downloads = Arc::new(AtomicUsize::new(0));
        let counted = downloads.clone();
        let served = Arc::new(OnceLock::<String>::new());
        let endpoint = served.clone();
        let source = FakeVertex::start_with(Box::new(move |seen, _| {
            let path = seen.path.split('?').next().unwrap_or_default();
            if let Some(id) = path.strip_prefix("/media/") {
                counted.fetch_add(1, Ordering::SeqCst);
                return Reply {
                    status: 200,
                    body: format!("opus-bytes-of-{id}"),
                    headers: vec![("Content-Type", "audio/ogg".to_owned())],
                };
            }
            let at = endpoint.get().map(String::as_str).unwrap_or_default();
            Reply::json(json!([
                {"id": "m1", "url": format!("{at}/media/m1")},
                {"id": "m2", "url": format!("{at}/media/m2")},
            ]))
        }));
        served.set(source.endpoint.clone()).expect("set once");
        let (model, _) = responder::start(Script::default());
        let host = source.endpoint.trim_start_matches("http://").to_owned();
        write(
            &dir,
            "manifests/memos-api/manifest.yaml",
            format!(
                "api_version: clyote/v1
kind: manifest
id: memos-api
version: 0.1.0
base_url: {}/
check: {{stream_names: [memos]}}
streams:
  - name: memos
    path: memos
    primary_key: [id]
    records_path: []
    files:
      url_path: [url]
      filename: \"{{{{ record.id }}}}.ogg\"
    schema:
      type: object
      required: [id]
      properties:
        id: {{type: string}}
        url: {{type: string}}
",
                source.endpoint
            ),
        );
        write(
            &dir,
            "pipelines/memos/pipeline.yaml",
            format!(
                "api_version: clyote/v1
kind: pipeline
id: memos
source:
  manifest: memos-api
  network:
    insecure_http_hosts: [\"{host}\"]
destination:
  manifest: local
  config:
    path: {}
    format: parquet
output:
  write_mode: overwrite
streams:
  - name: memos
    sync_mode: full_refresh
    files:
      allowed_origins: [\"https://{host}\"]
      content_types: [audio/ogg]
      max_file_bytes: 1048576
      max_run_bytes: 104857600
      max_files_per_run: 100
      timeouts: {{first_byte_seconds: 10, idle_seconds: 10, file_seconds: 60}}
enrich:
  memo-notes:
    input: {{stream: memos}}
    model:
      provider: vertex
      project: example-project
      location: global
      name: gemini-3.5-flash-lite
      thinking_budget: 0
      endpoint: {}
      pricing: {{input_text: 0.30, input_audio: 0.30, output: 2.50}}
    budget:
      max_tokens: 5000000
      period: month
    outputs:
      memo_notes:
        primary_key: [id]
        operations:
          transcript: {{kind: transcription}}
",
                dir.join("data").display(),
                model.endpoint
            ),
        );
        Self {
            dir,
            _source: source,
            model,
            downloads,
        }
    }

    fn typed(&self, args: &[&str]) -> (Option<i32>, String, String) {
        let mut command = Command::new(BINARY);
        command
            .args(args)
            .current_dir(&self.dir)
            .stdin(Stdio::null());
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CLYOTE_") {
                command.env_remove(name);
            }
        }
        let output = command.output().expect("the binary starts");
        (
            output.status.code(),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    }

    /// `clyote run` with the key `key` and `more`, which succeeds.
    fn run(&self, key: &str, more: &[&str]) -> String {
        let mut args = vec![
            "run",
            "--json",
            "--idempotency-key",
            key,
            "--pipeline",
            "pipelines/memos/pipeline.yaml",
        ];
        args.extend(more);
        let (code, stdout, stderr) = self.typed(&args);
        assert_eq!(code, Some(0), "{key}: {stdout} {stderr}");
        stdout
    }

    /// The status and the content type of each file row.
    fn files(&self) -> Value {
        let (code, stdout, stderr) = self.typed(&[
            "query",
            "pipelines/memos/pipeline.yaml",
            "SELECT _clyote_file_status AS status, _clyote_file_content_type AS content_type \
             FROM memos ORDER BY id",
        ]);
        assert_eq!(code, Some(0), "{stdout} {stderr}");
        let answer: Value = serde_json::from_str(stdout.trim()).expect("one object");
        answer["records"].clone()
    }
}

#[test]
fn a_reused_file_keeps_its_type_and_the_enrich_stage_reads_it() {
    let bundle = Bundle::new("reused");
    let typed = |status: &str| {
        json!([
            {"status": status, "content_type": "audio/ogg"},
            {"status": status, "content_type": "audio/ogg"},
        ])
    };
    let downloads = || bundle.downloads.load(Ordering::SeqCst);
    bundle.run("key-1", &[]);
    assert_eq!(bundle.files(), typed("stored"));

    let enriched = bundle.run("key-2", &["--with-enrich"]);
    assert_eq!(bundle.files(), typed("reused"), "{enriched}");
    assert_eq!(generate_calls(&bundle.model), 2, "{enriched}");
    assert_eq!(downloads(), 2, "a recorded file is not downloaded again");

    // Files an earlier release landed: nothing is written about them.
    std::fs::remove_dir_all(bundle.dir.join("data/_clyote/files")).expect("the records");
    bundle.run("key-3", &[]);
    assert_eq!(bundle.files(), typed("reused"));
    assert_eq!(downloads(), 4, "each file is downloaded once more");
    bundle.run("key-4", &[]);
    assert_eq!(bundle.files(), typed("reused"));
    assert_eq!(downloads(), 4);
}
