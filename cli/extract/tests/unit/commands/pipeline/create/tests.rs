//! The questions `create pipeline` asks on a terminal, and the cases where it asks none.
//!
//! The bundle of these tests writes to the `local` destination, which the `localfs` feature
//! compiles; a build without it has no destination of that type to ask about.
#![cfg_attr(not(feature = "localfs"), allow(dead_code, unused_imports))]
use super::*;
use clap::Parser;

#[derive(Parser)]
struct Wrapper {
    #[command(flatten)]
    args: CreateArgs,
}

/// A scripted terminal: each answer belongs to the question that names its value, and every
/// question asked is kept.
struct Script {
    answers: Vec<(&'static str, Vec<&'static str>)>,
    asked: Vec<String>,
    told: Vec<String>,
}

impl Script {
    fn new(answers: &[(&'static str, &[&'static str])]) -> Self {
        Self {
            answers: answers
                .iter()
                .map(|(name, given)| (*name, given.iter().rev().copied().collect()))
                .collect(),
            asked: Vec::new(),
            told: Vec::new(),
        }
    }
}

impl Prompter for Script {
    fn ask(&mut self, question: &str) -> Option<String> {
        self.asked.push(question.to_owned());
        // A question the script has no answer for is answered with a bare Enter.
        Some(
            self.answers
                .iter_mut()
                .find(|(name, _)| question.contains(*name))
                .and_then(|(_, given)| given.pop())
                .unwrap_or("")
                .to_owned(),
        )
    }
    fn tell(&mut self, line: &str) {
        self.told.push(line.to_owned());
    }
}

const TICKETS: &str = "\
api_version: clyote/v1
kind: manifest
id: tickets
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  required: [api_key, start_date]
  properties:
    api_key: {type: string, secret: true}
    start_date: {type: string, format: date}
    page_size: {type: integer, minimum: 1, maximum: 500, default: 100}
    note: {type: string}
base_url: https://api.example.com/v1/
auth:
  type: api_key
  header: X-Api-Key
  token: \"{{ config.api_key }}\"
streams:
  - name: tickets
    path: tickets
    records_path: [data]
    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%d\"
      start: \"{{ config.start_date }}\"
      start_param: updated_since
      inject_into: request_parameter
    schema: {type: object}
";

struct Bundle(PathBuf);

impl Bundle {
    fn new() -> Self {
        // `main` registers the destinations before it dispatches a command.
        crate::register_for_validation().expect("destinations register");
        let path =
            std::env::temp_dir().join(format!("clyote-create-unit-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(path.join("manifests/tickets")).unwrap();
        std::fs::write(path.join("manifests/tickets/manifest.yaml"), TICKETS).unwrap();
        Self(path)
    }

    fn args(&self, extra: &[&str]) -> CreateArgs {
        let dir = self.0.to_string_lossy().into_owned();
        let path = format!("path={}/data", self.0.display());
        let mut argv = vec![
            "create",
            "support",
            "--source",
            "tickets",
            "--destination",
            "local",
            "--destination-value",
            &path,
            "--destination-value",
            "format=parquet",
            "--dir",
            &dir,
        ];
        argv.extend_from_slice(extra);
        Wrapper::parse_from(argv).args
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn written(bundle: &Bundle) -> String {
    std::fs::read_to_string(bundle.0.join("pipelines/support/pipeline.yaml")).unwrap()
}

#[cfg(feature = "localfs")]
#[test]
fn a_terminal_is_asked_only_for_the_required_values_no_flag_gave() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("api_key", &["env:TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
    ]);
    let done = create(bundle.args(&[]), &mut script, true).map_err(|p| p[0].text());
    let done = done.unwrap();
    assert_eq!(script.asked.len(), 2, "{:?}", script.asked);
    let secret = script.asked.iter().find(|q| q.contains("api_key")).unwrap();
    assert!(secret.contains("reference"), "{:?}", script.asked);
    assert!(script.asked.iter().any(|q| q.contains("start_date")));
    let text = written(&bundle);
    assert!(text.contains("env:TICKETS_API_KEY"), "{text}");
    assert!(!text.contains("page_size"), "{text}");
    let command = done.equivalent.expect("the equivalent command is printed");
    assert!(
        command.contains("--source-secret api_key=env:TICKETS_API_KEY"),
        "{command}"
    );
    assert!(
        command.contains("--source-value start_date=2026-01-01"),
        "{command}"
    );
    assert!(command.ends_with("--yes"), "{command}");
}

#[cfg(feature = "localfs")]
#[test]
fn a_value_a_flag_gave_is_not_asked() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[("start_date", &["2026-01-01"])]);
    let args = bundle.args(&["--source-secret", "api_key=env:TICKETS_API_KEY"]);
    create(args, &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    assert_eq!(script.asked.len(), 1, "{:?}", script.asked);
    assert!(script.asked[0].contains("start_date"));
}

#[cfg(feature = "localfs")]
#[test]
fn a_secret_answer_must_be_a_reference_and_is_asked_again_until_it_is_one() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("api_key", &["sk-live-1234567890", "env:TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
    ]);
    create(bundle.args(&[]), &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    assert_eq!(script.asked.len(), 3, "{:?}", script.asked);
    let text = written(&bundle);
    assert!(!text.contains("sk-live-1234567890"), "{text}");
}

#[cfg(feature = "localfs")]
#[test]
fn a_required_secret_nobody_gave_is_written_as_a_reference_named_after_its_field() {
    for terminal in [false, true] {
        let bundle = Bundle::new();
        // At a terminal, an empty answer takes the reference shown.
        let mut script = Script::new(&[("api_key", &[""])]);
        let args = bundle.args(&["--source-value", "start_date=2026-01-01"]);
        let done = create(args, &mut script, terminal)
            .map_err(|p| p[0].text())
            .unwrap();
        assert_eq!(
            script.asked.len(),
            usize::from(terminal),
            "{:?}",
            script.asked
        );
        assert!(
            script
                .asked
                .iter()
                .all(|q| q.contains("[env:TICKETS_API_KEY]")),
            "{:?}",
            script.asked
        );
        assert!(written(&bundle).contains("api_key: env:TICKETS_API_KEY"));
        let last = fill::to_fill_lines(&done);
        assert!(
            last.contains("  TICKETS_API_KEY  (source api_key)\n"),
            "{last}"
        );
        assert!(last.contains("NAME=value lines of `.env`"), "{last}");
    }
}

#[cfg(feature = "localfs")]
#[test]
fn without_a_terminal_nothing_is_asked_and_every_missing_value_is_named() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("api_key", &["env:TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
    ]);
    let problems = create(bundle.args(&[]), &mut script, false)
        .err()
        .expect("missing values refuse");
    assert!(script.asked.is_empty());
    // The secret is not among them: its reference is written for the person to fill.
    assert_eq!(problems.len(), 1);
    assert!(
        problems
            .iter()
            .all(|problem| problem.code == "CLY-VALUE-REQUIRED")
    );
    assert!(!bundle.0.join("pipelines").exists());
}

#[cfg(feature = "localfs")]
#[test]
fn yes_never_asks_even_on_a_terminal() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("api_key", &["env:TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
    ]);
    let problems = create(bundle.args(&["--yes"]), &mut script, true)
        .err()
        .expect("missing values refuse");
    assert!(script.asked.is_empty());
    assert_eq!(problems.len(), 1);
}

#[cfg(feature = "localfs")]
#[test]
fn interactive_asks_for_the_optional_values_too_and_an_empty_answer_skips_one() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("api_key", &["env:TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
        ("note", &["a note"]),
    ]);
    let args = bundle.args(&["--interactive"]);
    create(args, &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    // page_size has a default, so it is not asked; `note` has none and is optional. The destination's
    // optional values are asked too, and a bare Enter skips each.
    let source: Vec<&String> = script
        .asked
        .iter()
        .filter(|q| q.starts_with("source "))
        .collect();
    assert_eq!(source.len(), 3, "{:?}", script.asked);
    assert!(source.iter().any(|q| q.contains("note")), "{source:?}");
    assert!(script.asked.iter().any(|q| q.starts_with("destination ")));
    assert!(written(&bundle).contains("a note"));
}

#[test]
fn interactive_without_a_terminal_is_refused() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[]);
    let problems = create(bundle.args(&["--interactive"]), &mut script, false)
        .err()
        .expect("interactive needs a terminal");
    assert_eq!(problems[0].code, "CLY-PIPELINE-INTERACTIVE-REFUSED");
}

#[test]
fn the_pipeline_file_is_block_yaml_that_reads_back_as_the_values_given() {
    let extract = json!({
        "source": {"manifest": "tickets", "config": {
            "date": "2026-01-01", "number_text": "0123", "word": "true", "empty": "",
            "note": "a: b # c", "template": "{{ now }}", "url": "https://example.test/v1/",
            "tags": ["a", "b"], "nested": [{"x": 1}, []], "none": {}, "limit": 250, "on": false
        }},
        "streams": [{"sync_mode": "full_refresh", "name": "tickets"}],
    });
    let text = render_pipeline("support", &extract);
    assert!(
        text.starts_with("# yaml-language-server: $schema="),
        "{text}"
    );
    assert!(
        text.contains("\nid: support\n\nextract:\n  source:\n    manifest: tickets\n    config:\n"),
        "{text}"
    );
    assert!(
        text.ends_with("\n  streams:\n    - name: tickets\n      sync_mode: full_refresh\n"),
        "{text}"
    );
    assert!(
        text.contains("\n      url: https://example.test/v1/\n"),
        "{text}"
    );
    let mut read: Value = serde_saphyr::from_str(&text).unwrap();
    let document = read.as_object_mut().unwrap();
    document.remove("api_version");
    document.remove("kind");
    assert_eq!(read, json!({"id": "support", "extract": extract}), "{text}");
}

/// `create pipeline` with these arguments in the bundle, and nothing else.
fn bare(bundle: &Bundle, arguments: &[&str]) -> CreateArgs {
    let dir = bundle.0.to_string_lossy().into_owned();
    let mut argv = vec!["create", "--dir", &dir];
    argv.extend_from_slice(arguments);
    Wrapper::parse_from(argv).args
}

fn refusal(result: Result<Done, Vec<Problem>>) -> String {
    result.err().expect("a refusal")[0].text()
}

#[test]
fn without_a_terminal_a_missing_name_or_source_names_its_option() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[]);
    let text = refusal(create(bare(&bundle, &[]), &mut script, false));
    assert!(text.contains("create pipeline PIPELINE"), "{text}");
    let text = refusal(create(bare(&bundle, &["support"]), &mut script, false));
    assert!(text.contains("--from-openapi FILE|URL"), "{text}");
    assert!(script.asked.is_empty());
    assert!(!bundle.0.join("pipelines").exists());
}

#[test]
fn a_manifest_of_that_name_is_not_written_over() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[]);
    let text = refusal(create(
        bare(
            &bundle,
            &["tickets", "--url", "https://api.example.test/v1/orders"],
        ),
        &mut script,
        false,
    ));
    assert!(text.contains("--source tickets"), "{text}");
    assert_eq!(
        std::fs::read_to_string(bundle.0.join("manifests/tickets/manifest.yaml")).unwrap(),
        TICKETS
    );
}

#[cfg(feature = "localfs")]
#[test]
fn a_terminal_is_asked_for_the_name_the_source_and_the_destination() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("Name of the pipeline", &["support"]),
        ("Source:", &["tickets"]),
        ("Destination, or none", &[""]),
        ("destination format", &["parquet"]),
        ("api_key", &["env:TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
    ]);
    let done = create(bare(&bundle, &[]), &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    assert!(written(&bundle).contains("manifest: local"));
    let text = summary(&done);
    assert!(
        text.contains("manifests/tickets/manifest.yaml  the source"),
        "{text}"
    );
    // The project had the manifest: it is used, and only the Pipeline is said to be written.
    let steps = summary_steps(&done);
    let line_of = |path: &str| steps.lines().find(|line| line.contains(path)).unwrap();
    let manifest = line_of("manifests/tickets/manifest.yaml");
    assert!(manifest.contains("Uses"), "{steps}");
    assert!(!manifest.contains("Wrote"), "{steps}");
    assert!(
        line_of("pipelines/support/pipeline.yaml").contains("Wrote"),
        "{steps}"
    );
    assert!(
        text.contains("pipelines/support/pipeline.yaml  connects tickets to local"),
        "{text}"
    );
    assert!(text.contains(" sample support\n"), "{text}");
    // The reference typed is the one the variable is read from, so it is still to set.
    assert!(
        text.contains(" run support\n\nSet before running, as environment variables"),
        "{text}"
    );
    assert!(
        text.ends_with("  TICKETS_API_KEY  (source api_key)\n"),
        "{text}"
    );
    let command = done.equivalent.expect("the equivalent command is printed");
    assert!(
        command.starts_with("clyote create pipeline support --source tickets"),
        "{command}"
    );
    assert!(command.contains("--destination local"), "{command}");
}

#[cfg(feature = "localfs")]
#[test]
fn a_plan_says_what_would_be_written_and_writes_nothing() {
    let bundle = Bundle::new();
    let args = bundle.args(&[
        "--source-secret",
        "api_key=env:TICKETS_API_KEY",
        "--source-value",
        "start_date=2026-01-01",
        "--plan",
    ]);
    let done = create(args, &mut Script::new(&[]), false)
        .map_err(|p| p[0].text())
        .unwrap();
    let document = done.planned.as_deref().expect("a plan holds the Pipeline");
    let text = plan_summary(&done, document);
    assert!(text.starts_with("Nothing was written."), "{text}");
    assert!(
        text.contains("\n  pipelines/support/pipeline.yaml\n"),
        "{text}"
    );
    assert!(text.contains("\nid: support\n"), "{text}");
    assert!(!bundle.0.join("pipelines").exists());
    assert!(!bundle.0.join("product.lock").exists());
}

/// Every file and folder below `folder`, with the bytes of each file.
#[cfg(all(unix, feature = "localfs"))]
fn listing(folder: &std::path::Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    let mut found = std::collections::BTreeMap::new();
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(listing(&path));
            found.insert(path, Vec::new());
        } else {
            let bytes = std::fs::read(&path).unwrap();
            found.insert(path, bytes);
        }
    }
    found
}

/// Sets the mode of `folder` and of every folder below it.
#[cfg(all(unix, feature = "localfs"))]
fn set_folder_mode(folder: &std::path::Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(folder, std::fs::Permissions::from_mode(mode)).unwrap();
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            set_folder_mode(&path, mode);
        }
    }
}

#[cfg(all(unix, feature = "localfs"))]
#[test]
fn a_plan_works_on_a_bundle_that_cannot_be_written() {
    let bundle = Bundle::new();
    let args = bundle.args(&[
        "--source-secret",
        "api_key=env:TICKETS_API_KEY",
        "--source-value",
        "start_date=2026-01-01",
        "--plan",
    ]);
    let before = listing(&bundle.0);
    set_folder_mode(&bundle.0, 0o555);

    let done = create(args, &mut Script::new(&[]), false).map_err(|p| p[0].text());
    set_folder_mode(&bundle.0, 0o755);

    assert!(done.unwrap().planned.is_some());
    assert_eq!(listing(&bundle.0), before);
}

#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn a_draft_whose_api_does_not_answer_is_written_only_when_the_person_says_so() {
    // Nothing listens on port 1: the sample fails.
    const URL: &str = "https://127.0.0.1:1/v1/orders";
    let bundle = Bundle::new();
    let mut script = Script::new(&[]);
    let text = refusal(create(
        bare(
            &bundle,
            &["shop", "--url", URL, "--stream", "orders", "--yes"],
        ),
        &mut script,
        true,
    ));
    assert!(text.contains("CLY-PIPELINE-SAMPLE-FAILED"), "{text}");
    assert!(!bundle.0.join("manifests/shop").exists());
    assert!(!bundle.0.join("pipelines").exists());

    let mut script = Script::new(&[
        ("Write the files without a sample?", &["y"]),
        ("Destination, or none", &["none"]),
    ]);
    let done = create(bare(&bundle, &["shop", "--url", URL]), &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    let manifest = std::fs::read_to_string(bundle.0.join("manifests/shop/manifest.yaml")).unwrap();
    assert!(manifest.contains("https://127.0.0.1:1/v1/"), "{manifest}");
    assert!(bundle.0.join("pipelines/shop/pipeline.yaml").is_file());
    let text = summary(&done);
    assert!(text.contains("it has no destination yet"), "{text}");
    assert!(!text.contains(" run shop"), "{text}");

    // With `--stream NAME=PATH` the URL is the base, as `create manifest` reads it.
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("Write the files without a sample?", &["y"]),
        ("Destination, or none", &["none"]),
    ]);
    let declared = [
        "shop",
        "--url",
        "https://127.0.0.1:1/v1",
        "--stream",
        "orders=open/orders",
    ];
    create(bare(&bundle, &declared), &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    let manifest = std::fs::read_to_string(bundle.0.join("manifests/shop/manifest.yaml")).unwrap();
    assert!(manifest.contains("https://127.0.0.1:1/v1/"), "{manifest}");
    assert!(manifest.contains("path: open/orders"), "{manifest}");
}

#[test]
fn a_url_splits_into_its_base_and_the_path_of_its_list() {
    for (url, base, path) in [
        (
            "https://api.example.test/v1/orders?status=open&tags=a/b#top",
            "https://api.example.test/v1/",
            "orders?status=open&tags=a/b",
        ),
        (
            "https://api.example.test/orders/",
            "https://api.example.test/",
            "orders/",
        ),
    ] {
        assert_eq!(
            guided::split_url(url),
            Some((base.to_owned(), path.to_owned())),
            "{url}"
        );
    }
    for url in [
        "https://api.example.test",
        "https://api.example.test/",
        "orders",
    ] {
        assert_eq!(guided::split_url(url), None, "{url}");
    }
}

#[test]
fn the_field_that_holds_the_records_is_found_in_a_response() {
    let found = |body: Value| crate::commands::manifest::records::records_field(&body);
    assert_eq!(found(json!([{"id": 1}])), Ok(None));
    assert_eq!(
        found(json!({"data": [{"id": 1}], "next": null})),
        Ok(Some("data".to_owned()))
    );
    assert_eq!(
        found(json!({"response": {"orders": [{"id": 1}]}})),
        Ok(Some("response.orders".to_owned()))
    );
    assert_eq!(
        found(json!({"items": [], "total": 0})),
        Ok(Some("items".to_owned()))
    );
    // One record with an id of its own is the record.
    assert_eq!(found(json!({"id": 7, "lines": [{"sku": "a"}]})), Ok(None));
    assert_eq!(
        found(json!({"results": [{}], "errors": [{}]})),
        Ok(Some("results".to_owned()))
    );
    assert_eq!(
        found(json!({"orders": [{}], "users": [{}]})),
        Err(vec!["orders".to_owned(), "users".to_owned()])
    );
}

#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn a_credential_in_an_address_is_refused_before_any_request_and_not_repeated() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let bundle = Bundle::new();
    for (flag, address) in [
        (
            "--from-openapi",
            format!("http://reader:s3cret@127.0.0.1:{port}/openapi.yaml"),
        ),
        (
            "--from-openapi",
            format!("http://127.0.0.1:{port}/openapi.yaml?access_token=s3cret"),
        ),
        (
            "--from-openapi",
            format!("http://127.0.0.1:{port}/openapi.yaml?X-Amz-Signature=s3cret"),
        ),
        (
            "--url",
            format!("https://reader:s3cret@127.0.0.1:{port}/v1/orders"),
        ),
        (
            "--url",
            format!("https://127.0.0.1:{port}/v1/orders?api_key=s3cret"),
        ),
        (
            "--url",
            format!("https://127.0.0.1:{port}/v1/orders?X-Amz-Signature=s3cret"),
        ),
    ] {
        let mut argv = vec!["shop", flag, address.as_str(), "--yes"];
        if flag == "--url" {
            argv.extend(["--stream", "orders"]);
        }
        let mut script = Script::new(&[]);
        let text = refusal(create(bare(&bundle, &argv), &mut script, false));
        assert!(!text.contains("s3cret"), "{address}: {text}");
        assert!(
            !script.told.iter().any(|line| line.contains("s3cret")),
            "{:?}",
            script.told
        );
        let asked = listener.accept().map(|_| ()).map_err(|error| error.kind());
        assert_eq!(
            asked,
            Err(std::io::ErrorKind::WouldBlock),
            "{address} was requested"
        );
    }
    assert!(!bundle.0.join("manifests/shop").exists());
}

/// A Pipeline to the local destination without any destination value.
#[cfg(feature = "localfs")]
const SUGGESTED: [&str; 9] = [
    "support",
    "--source",
    "tickets",
    "--destination",
    "local",
    "--source-secret",
    "api_key=env:TICKETS_API_KEY",
    "--source-value",
    "start_date=2026-01-01",
];

#[cfg(feature = "localfs")]
#[test]
fn without_a_terminal_the_values_the_destination_suggests_are_taken_and_written() {
    let bundle = Bundle::new();
    let args = bare(&bundle, &SUGGESTED);
    let done = create(args, &mut Script::new(&[]), false)
        .map_err(|p| p[0].text())
        .unwrap();
    let pipeline = written(&bundle);
    assert!(pipeline.contains("    format: parquet\n"), "{pipeline}");
    // A local destination needs no path: it keeps its folders in the project.
    assert!(!pipeline.contains("path:"), "{pipeline}");
    let ignored = std::fs::read_to_string(bundle.0.join(".gitignore")).unwrap();
    for line in ["/control/", "/data/"] {
        assert!(ignored.lines().any(|held| held == line), "{ignored}");
    }
    // A full refresh replaces the rows: appending it would add them all again each run.
    assert!(pipeline.contains("  write_mode: overwrite\n"), "{pipeline}");
    let text = summary(&done);
    assert!(text.contains("Write mode overwrite"), "{text}");
    assert!(text.contains("destination format = parquet"), "{text}");
    assert!(!text.contains("destination path"), "{text}");
}

#[cfg(feature = "localfs")]
#[test]
fn a_question_shows_the_choices_and_the_suggestion_that_enter_takes() {
    let bundle = Bundle::new();
    let args = bare(&bundle, &SUGGESTED);
    let mut script = Script::new(&[]);
    let done = create(args, &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    let asked = script.asked.join("\n");
    assert!(
        asked.contains("(avro, parquet, csv, orc or jsonl; required) [parquet]:"),
        "{asked}"
    );
    assert!(!asked.contains("destination path"), "{asked}");
    assert!(!written(&bundle).contains("path:"));
    assert!(done.suggested.is_empty());
}

#[test]
fn a_refusal_for_a_missing_value_lists_its_choices() {
    let values = values_of(
        &json!({"type": "object", "required": ["region"], "properties": {
            "region": {"type": "string", "enum": ["eu", "us"]}
        }}),
        Role::Source,
    );
    let text = missing_problem("support", &values[0]).text();
    assert!(text.contains("one of eu or us."), "{text}");
}

#[cfg(feature = "localfs")]
#[test]
fn a_write_mode_that_was_given_wins_and_an_incremental_read_appends() {
    for (extra, expected) in [
        (["--write-mode", "append"], "append"),
        (["--mode", "incremental"], "append"),
    ] {
        let bundle = Bundle::new();
        let mut args = SUGGESTED.to_vec();
        args.extend(extra);
        let done = create(bare(&bundle, &args), &mut Script::new(&[]), false)
            .map_err(|p| p[0].text())
            .unwrap();
        assert_eq!(done.write_mode.as_deref(), Some(expected), "{extra:?}");
        assert!(
            written(&bundle).contains(&format!("  write_mode: {expected}\n")),
            "{extra:?}"
        );
    }
}

/// The answers of a run that is asked every question of a new Pipeline into `local`.
#[cfg(feature = "localfs")]
fn answering(record_as: &'static [&'static str]) -> Script {
    Script::new(&[
        ("Name of the pipeline", &["support"]),
        ("Source:", &["tickets"]),
        ("Destination, or none", &[""]),
        ("Record as", record_as),
        ("destination format", &["parquet"]),
        ("api_key", &["env:TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
    ])
}

#[cfg(feature = "localfs")]
#[test]
fn create_asks_how_the_record_is_written_after_the_destination() {
    let bundle = Bundle::new();
    let mut script = answering(&["flat"]);
    let done = create(bare(&bundle, &[]), &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    let asked = |part: &str| script.asked.iter().position(|q| q.contains(part));
    let destination = asked("Destination, or none").expect("the destination is asked");
    assert_eq!(
        asked("Record as [fields]:"),
        Some(destination + 1),
        "{:?}",
        script.asked
    );
    let told = script.told.join("\n");
    for word in ["  fields  ", "  flat    ", "  json    "] {
        assert!(told.contains(word), "{told}");
    }
    assert!(written(&bundle).contains("    record_as: flat\n"));
    let command = done.equivalent.expect("the equivalent command is printed");
    assert!(command.contains(" --record-as flat "), "{command}");
}

#[cfg(feature = "localfs")]
#[test]
fn create_writes_no_key_for_fields() {
    let bundle = Bundle::new();
    let done = create(bare(&bundle, &[]), &mut answering(&[""]), true)
        .map_err(|p| p[0].text())
        .unwrap();
    assert!(!written(&bundle).contains("record_as"));
    let command = done.equivalent.expect("the equivalent command is printed");
    assert!(!command.contains("--record-as"), "{command}");
    // The word given as a flag writes no key either.
    let bundle = Bundle::new();
    let mut args = SUGGESTED.to_vec();
    args.extend(["--record-as", "fields"]);
    create(bare(&bundle, &args), &mut Script::new(&[]), false)
        .map_err(|p| p[0].text())
        .unwrap();
    assert!(!written(&bundle).contains("record_as"));
}

#[cfg(feature = "localfs")]
#[test]
fn a_destination_given_by_its_flag_is_not_asked_how_records_are_written() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[]);
    create(bare(&bundle, &SUGGESTED), &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    assert!(
        script.asked.iter().all(|q| !q.contains("Record as")),
        "{:?}",
        script.asked
    );
}

#[test]
fn create_does_not_ask_for_kafka() {
    crate::register_for_validation().expect("destinations register");
    let mut script = Script::new(&[]);
    for destination in ["kafka", "pubsub", "devnull"] {
        let word = guided::record_as(&mut script, destination, "manifest")
            .map_err(|p| p[0].text())
            .unwrap();
        assert_eq!(word, None, "{destination}");
    }
    assert!(script.asked.is_empty() && script.told.is_empty());
}

#[cfg(feature = "localfs")]
#[test]
fn a_files_source_is_not_offered_flat_and_a_view_source_is_not_asked() {
    let mut script = Script::new(&[("Record as", &["flat", "json"])]);
    let word = guided::record_as(&mut script, "local", "files")
        .map_err(|p| p[0].text())
        .unwrap();
    assert_eq!(word.as_deref(), Some("json"));
    assert_eq!(script.asked.len(), 2, "flat is not an answer here");
    assert!(!script.told.join("\n").contains("  flat  "));
    let mut script = Script::new(&[]);
    let word = guided::record_as(&mut script, "local", "clyote-view")
        .map_err(|p| p[0].text())
        .unwrap();
    assert_eq!(word, None);
    assert!(script.asked.is_empty());
}

#[cfg(all(feature = "localfs", feature = "duckdb"))]
#[test]
fn a_source_that_gives_objects_as_text_is_not_offered_flat() {
    crate::register_for_validation().expect("destinations register");
    let mut script = Script::new(&[("Record as", &["flat", "json"])]);
    let word = guided::record_as(&mut script, "local", "duckdb")
        .map_err(|p| p[0].text())
        .unwrap();
    assert_eq!(word.as_deref(), Some("json"));
    assert_eq!(script.asked.len(), 2, "flat is not an answer here");
    assert!(!script.told.join("\n").contains("  flat  "));
}

#[cfg(feature = "localfs")]
#[test]
fn the_equivalent_command_holds_record_as() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[("api_key", &["env:TICKETS_API_KEY"])]);
    let args = bundle.args(&[
        "--source-value",
        "start_date=2026-01-01",
        "--record-as",
        "flat",
    ]);
    let done = create(args, &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    let command = done.equivalent.expect("the equivalent command is printed");
    assert!(command.contains(" --record-as flat "), "{command}");
    assert!(written(&bundle).contains("    record_as: flat\n"));
}

#[cfg(feature = "localfs")]
#[test]
fn create_json_writes_no_schema() {
    let bundle = Bundle::new();
    let mut args = SUGGESTED.to_vec();
    args.extend(["--record-as", "json"]);
    create(bare(&bundle, &args), &mut Script::new(&[]), false)
        .map_err(|p| p[0].text())
        .unwrap();
    let pipeline = written(&bundle);
    assert!(pipeline.contains("    record_as: json\n"), "{pipeline}");
    assert!(!pipeline.contains("schema:"), "{pipeline}");
}

#[test]
fn record_as_without_a_destination_is_refused() {
    let bundle = Bundle::new();
    let text = refusal(create(
        bare(
            &bundle,
            &["support", "--source", "tickets", "--record-as", "json"],
        ),
        &mut Script::new(&[]),
        false,
    ));
    assert!(text.contains("--record-as needs --destination"), "{text}");
}

/// The pointer of a diagnostic closes the line of its message, so a message of several lines goes
/// without it.
#[test]
fn a_refusal_of_several_lines_ends_with_its_last_line() {
    let bundle = Bundle::new();
    let document = bundle.0.join("empty.json");
    std::fs::write(
        &document,
        r#"{"openapi":"3.0.0","info":{"title":"t","version":"1"},"paths":{"/pet/{petId}":{"get":{}}}}"#,
    )
    .unwrap();
    let document = document.to_string_lossy().into_owned();
    let text = refusal(create(
        bare(&bundle, &["pets", "--from-openapi", &document]),
        &mut Script::new(&[]),
        false,
    ));
    assert!(
        text.ends_with("skipped GET /pet/{petId}: path parameter requires parent/partition router"),
        "{text}"
    );
}

#[test]
fn the_next_commands_name_the_file_where_names_are_looked_up_elsewhere() {
    let file = "pipelines/orders/pipeline.yaml";
    let here = std::env::temp_dir();
    let project = here.display().to_string();
    for setting in [None, Some(project.as_str())] {
        let (target, why) = told::called(setting, &here, "orders", file);
        assert_eq!((target, why), ("orders", None), "{setting:?}");
    }
    let (target, why) = told::called(Some("gs://example-bucket/config"), &here, "orders", file);
    assert_eq!(target, file);
    let why = why.unwrap();
    assert!(why.starts_with("CLYOTE_CONFIG_LOCATION"), "{why}");
}

/// The shape of the published sources one schema cannot hold: `id` is a number in one stream and
/// text in another, and `login` is a column of one stream only.
#[cfg(all(feature = "localfs", feature = "duckdb"))]
const UNLIKE_STREAMS: &str = "\
api_version: clyote/v1
kind: manifest
id: tickets
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  required: [api_key]
  properties:
    api_key: {type: string, secret: true}
base_url: https://api.example.com/v1/
auth:
  type: api_key
  header: X-Api-Key
  token: \"{{ config.api_key }}\"
streams:
  - name: users
    path: users
    records_path: [data]
    primary_key: [id]
    schema:
      type: object
      properties: {id: {type: integer}, login: {type: string}}
  - name: groups
    path: groups
    records_path: [data]
    primary_key: [id]
    schema:
      type: object
      properties: {id: {type: string}, title: {type: string}}
";

#[cfg(all(feature = "localfs", feature = "duckdb"))]
#[test]
fn streams_unlike_each_other_are_created_into_duckdb_each_with_its_own_columns() {
    let bundle = Bundle::new();
    std::fs::write(
        bundle.0.join("manifests/tickets/manifest.yaml"),
        UNLIKE_STREAMS,
    )
    .unwrap();
    let dir = bundle.0.to_string_lossy().into_owned();
    let database = format!("path={}/app.duckdb", bundle.0.display());
    let args = Wrapper::parse_from([
        "create",
        "support",
        "--source",
        "tickets",
        "--source-secret",
        "api_key=env:TICKETS_API_KEY",
        "--destination",
        "duckdb",
        "--destination-value",
        &database,
        "--stream",
        "users",
        "--stream",
        "groups",
        "--dir",
        &dir,
    ])
    .args;
    // `create` loads the Pipeline it is about to write, so what it wrote is what a run reads.
    create(args, &mut Script::new(&[]), false)
        .map_err(|p| p[0].text())
        .unwrap();
    let pipeline = written(&bundle);
    assert!(pipeline.contains("name: users"), "{pipeline}");
    assert!(pipeline.contains("name: groups"), "{pipeline}");
    assert!(
        !pipeline.contains("schema:") && !pipeline.contains("stream_schemas"),
        "the manifest declares the columns: {pipeline}"
    );
}
