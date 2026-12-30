//! The page `docs/operations/rag-web-pages.md`, run: its three files over web pages served on the
//! loopback address, as a sample and as a run, and what a wrong number or a page that cannot be
//! read says.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use serde_json::Value;

const BINARY: &str = env!("CARGO_BIN_EXE_clyote");

/// The sections of the long page: more text than one chunk of 1,200 characters holds.
fn pricing() -> String {
    let sections: String = (1..=4)
        .map(|number| {
            let sentence = format!("Plan {number} costs {number} units a month. ");
            format!("<h2>Plan {number}</h2><p>{}</p>", sentence.repeat(20))
        })
        .collect();
    format!("<!doctype html><html><body><h1>Pricing</h1>{sections}</body></html>")
}

/// The body and `Content-Type` of the page at `path`.
fn page(path: &str) -> (u16, &'static str, Vec<u8>) {
    let html = "text/html; charset=utf-8";
    match path {
        "/install" => (
            200,
            html,
            b"<!doctype html><html><head><title>Tab</title><style>p { color: red }</style></head>\
<body><nav><a href=\"/\">Home</a></nav><h1>Install</h1><p>Run <code>sh install.sh</code> to install.</p>\
<div hidden>not shown</div><script>var secret = 1;</script></body></html>"
                .to_vec(),
        ),
        // `é` as one byte of Windows-1252.
        "/quickstart" => (
            200,
            "text/html; charset=windows-1252",
            b"<html><body><h1>Quickstart</h1><p>Caf\xe9 first.</p></body></html>".to_vec(),
        ),
        "/pricing" => (200, html, pricing().into_bytes()),
        "/untitled" => (
            200,
            html,
            b"<html><body><p>Home</p><p>About this site.</p></body></html>".to_vec(),
        ),
        "/broken" => (200, html, b"<html><p>\xff</p></html>".to_vec()),
        _ => (404, html, b"<html><p>Not found</p></html>".to_vec()),
    }
}

/// The host and port of a server of those pages. Its thread ends with the test process.
fn serve() -> String {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("a port");
    let address = server.server_addr().to_ip().expect("an IP address");
    std::thread::spawn(move || {
        for request in server.incoming_requests() {
            let (status, content_type, body) = page(request.url());
            let header = tiny_http::Header::from_bytes(&b"Content-Type"[..], content_type)
                .expect("a header");
            let response = tiny_http::Response::from_data(body)
                .with_status_code(status)
                .with_header(header);
            let _ = request.respond(response);
        }
    });
    address.to_string()
}

/// The fenced blocks of the documentation page that name their file in their first line.
fn documented_files() -> Vec<(String, String)> {
    let page = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/operations/rag-web-pages.md"),
    )
    .expect("the page");
    let mut found = Vec::new();
    let mut open: Option<String> = None;
    for line in page.lines() {
        match &mut open {
            None if matches!(line, "```yaml" | "```sql") => open = Some(String::new()),
            Some(_) if line == "```" => {
                let body = open.take().unwrap_or_default();
                let first = body.lines().next().unwrap_or_default();
                let path = first.trim_start_matches(['#', '-']).trim();
                if path.starts_with("manifests/") || path.starts_with("pipelines/") {
                    found.push((path.to_owned(), body));
                }
            }
            Some(body) => {
                body.push_str(line);
                body.push('\n');
            }
            None => {}
        }
    }
    assert_eq!(found.len(), 3, "the page shows its three files");
    found
}

/// The project of the documentation page, over the server at `host`.
struct Project(PathBuf);

impl Project {
    fn new(name: &str, host: &str) -> Self {
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("web-pages-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        for (path, body) in documented_files() {
            let file = dir.join(path);
            std::fs::create_dir_all(file.parent().expect("a parent")).expect("a folder");
            std::fs::write(file, body).expect("a file");
        }
        let project = Self(dir);
        project.change(
            "manifests/docs-site/manifest.yaml",
            "https://docs.example.com/",
            &format!("http://{host}/"),
        );
        project.change(
            "pipelines/docs-pages/pipeline.yaml",
            "    manifest: docs-site\n",
            &format!(
                "    manifest: docs-site\n    network:\n      insecure_http_hosts: [\"{host}\"]\n"
            ),
        );
        project
    }

    fn change(&self, file: &str, old: &str, new: &str) {
        let path = self.0.join(file);
        let text = std::fs::read_to_string(&path).expect("the file");
        assert!(text.contains(old), "no `{old}` in {text}");
        std::fs::write(path, text.replace(old, new)).expect("a file");
    }

    fn clyote(&self, args: &[&str]) -> Output {
        let mut command = Command::new(BINARY);
        command
            .args(args)
            .current_dir(&self.0)
            .stdin(Stdio::null())
            .env("HOME", self.0.join("home"))
            .env("NO_PROXY", "127.0.0.1")
            .env("no_proxy", "127.0.0.1");
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CLYOTE_") {
                command.env_remove(name);
            }
        }
        command.output().expect("the binary starts")
    }

    /// `clyote` with `args`, which must succeed: its standard output.
    fn done(&self, args: &[&str]) -> String {
        let output = self.clyote(args);
        assert_eq!(output.status.code(), Some(0), "{args:?}: {}", said(&output));
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    /// `clyote` with `args`, which must fail: everything it said.
    fn refused(&self, args: &[&str]) -> String {
        let output = self.clyote(args);
        assert_ne!(output.status.code(), Some(0), "{args:?}: {}", said(&output));
        said(&output)
    }

    /// The chunks, of the sample or of what was run.
    fn chunks(&self, sample: bool) -> Vec<Value> {
        let sql = "SELECT page, chunk_index, text FROM transformed.page_chunks ORDER BY page, chunk_index";
        let mut args = vec!["query", "pipeline", "docs-pages", sql];
        if sample {
            args.insert(3, "--sample");
        }
        let stdout = self.done(&args);
        let answer: Value = serde_json::from_str(stdout.trim()).expect("one object");
        answer["records"].as_array().expect("records").clone()
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn said(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn check_chunks(chunks: &[Value]) {
    let of = |page: &str| -> Vec<&Value> {
        chunks
            .iter()
            .filter(|chunk| chunk["page"] == page)
            .collect()
    };
    let install = of("install");
    assert_eq!(install.len(), 1, "{chunks:?}");
    assert_eq!(install[0]["chunk_index"], 0, "{chunks:?}");
    assert_eq!(
        install[0]["text"], "# Install\n\nRun `sh install.sh` to install.",
        "{chunks:?}"
    );
    assert_eq!(of("quickstart")[0]["text"], "# Quickstart\n\nCafé first.");
    let pricing = of("pricing");
    assert!(pricing.len() > 1, "{chunks:?}");
    for (index, chunk) in pricing.iter().enumerate() {
        assert_eq!(chunk["chunk_index"], index, "{chunk}");
        let text = chunk["text"].as_str().expect("a text");
        assert!(text.chars().count() <= 1200, "{chunk}");
    }
}

#[test]
fn the_documented_pipeline_turns_web_pages_into_chunks() {
    let project = Project::new("run", &serve());
    project.done(&["validate", "pipeline", "docs-pages"]);

    // A sample reads one page of a stream unless it is asked for more.
    project.done(&["run", "pipeline", "docs-pages", "--sample", "--pages", "3"]);
    check_chunks(&project.chunks(true));

    project.done(&["run", "pipeline", "docs-pages"]);
    check_chunks(&project.chunks(false));
}

#[test]
fn a_page_without_a_title_keeps_all_its_text() {
    let project = Project::new("untitled", &serve());
    project.change(
        "pipelines/docs-pages/pipeline.yaml",
        "        - install\n        - quickstart\n        - pricing\n",
        "        - untitled\n",
    );
    project.done(&["run", "pipeline", "docs-pages"]);
    let chunks = project.chunks(false);
    assert_eq!(chunks.len(), 1, "{chunks:?}");
    assert_eq!(chunks[0]["text"], "Home\n\nAbout this site.", "{chunks:?}");
}

#[test]
fn a_wrong_number_of_chunk_text_is_refused_by_validate() {
    for (numbers, message) in [
        (
            "0, 0",
            "chunk_text: size must be a whole number from 1 to 100000",
        ),
        (
            "1200, 1200",
            "chunk_text: overlap must be a whole number from 0 to less than size",
        ),
    ] {
        let project = Project::new("validate", "127.0.0.1:9");
        project.change(
            "pipelines/docs-pages/sql/page_chunks.sql",
            "1200, 150",
            numbers,
        );
        let said = project.refused(&["validate", "pipeline", "docs-pages"]);
        assert!(said.contains(message), "{numbers}: {said}");
    }
}

#[test]
fn a_page_that_cannot_be_read_is_named_with_the_reason() {
    let host = serve();
    let project = Project::new("refused", &host);
    let pipeline = "pipelines/docs-pages/pipeline.yaml";
    project.change(
        pipeline,
        "        - install\n        - quickstart\n        - pricing\n",
        "        - broken\n",
    );
    let said = project.refused(&["run", "pipeline", "docs-pages"]);
    let message =
        format!("CLY-EXECUTION-TEXT-ENCODING: the page http://{host}/broken is not UTF-8 text");
    assert!(said.contains(&message), "{said}");

    project.change(pipeline, "        - broken\n", "        - pricing\n");
    project.change(
        pipeline,
        "extract:\n",
        "extract:\n  limits:\n    max_response_bytes: 100\n",
    );
    let said = project.refused(&["run", "pipeline", "docs-pages"]);
    let message = format!(
        "CLY-RUN-BUDGET: the page http://{host}/pricing is larger than limits.max_response_bytes (100 bytes)"
    );
    assert!(said.contains(&message), "{said}");
}
