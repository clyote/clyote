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

/// A sample of the same source is offered to a person at a terminal, and taken by nobody else.
#[cfg(feature = "localfs")]
#[test]
fn the_sample_of_a_source_is_the_default_of_each_question() {
    let bundle = Bundle::new();
    let sampled = |extra: &[&str]| {
        let mut args = bundle.args(extra);
        args.from_sample = Some(alone::FromSample {
            day: "2026-12-27".to_owned(),
            given: clyote_runtime::samples::Remembered {
                values: [
                    ("start_date".to_owned(), json!("2026-02-01")),
                    ("page_size".to_owned(), json!(50)),
                ]
                .into(),
                secrets: [("api_key".to_owned(), "env:SAMPLED_KEY".to_owned())].into(),
                ..Default::default()
            },
        });
        args
    };
    let mut script = Script::new(&[]);
    let refused = create(sampled(&["--yes"]), &mut script, true);
    assert!(refused.is_err(), "a value was taken with --yes");
    assert!(script.told.is_empty(), "{:?}", script.told);

    let mut script = Script::new(&[]);
    create(sampled(&[]), &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    let from = script
        .told
        .iter()
        .filter(|line| *line == "From the sample of 2026-12-27:")
        .count();
    assert_eq!(from, 1, "{:?}", script.told);
    let text = written(&bundle);
    for taken in ["2026-02-01", "page_size: 50", "env:SAMPLED_KEY"] {
        assert!(text.contains(taken), "{taken}: {text}");
    }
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

/// A pasted secret in capitals is not the name of a variable: it is asked again, and repeated
/// nowhere.
#[cfg(feature = "localfs")]
#[test]
fn a_pasted_secret_in_capitals_is_not_taken_for_a_variable() {
    let bundle = Bundle::new();
    let pasted = ["SK_LIVE_ABCDEF1234", "PAT_9F8E7D6C"];
    let mut script = Script::new(&[
        ("api_key", &[pasted[0], pasted[1], "TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
    ]);
    let done = create(bundle.args(&[]), &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    let said = format!(
        "{}{}{:?}",
        written(&bundle),
        done.equivalent.unwrap(),
        script.told
    );
    assert!(said.contains("env:TICKETS_API_KEY"), "{said}");
    assert!(pasted.iter().all(|text| !said.contains(text)), "{said}");
    assert!(
        script.told.iter().any(|line| line.trim() == "this takes the name of the variable that holds the secret, never the secret itself: write env:NAME"),
        "{:?}",
        script.told
    );
}

/// A variable that is set is named by its own name, whatever it is called.
#[cfg(feature = "localfs")]
#[test]
fn a_variable_that_is_set_is_taken_by_its_bare_name() {
    let bundle = Bundle::new();
    // Set in every test process, and no name of a credential.
    let mut script = Script::new(&[
        ("api_key", &["CARGO_MANIFEST_DIR"]),
        ("start_date", &["2026-01-01"]),
    ]);
    create(bundle.args(&["--plan"]), &mut script, true)
        .map(drop)
        .map_err(|p| p[0].text())
        .unwrap();
    assert_eq!(script.asked.len(), 2, "{:?}", script.asked);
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
    assert!(text.contains("\nNext in "), "{text}");
    assert!(!text.contains("after a look"), "{text}");
    // What else was written is said on one line.
    let also = text
        .lines()
        .find(|line| line.starts_with("Also wrote: "))
        .unwrap();
    for file in [".gitignore", "product.lock"] {
        assert!(also.contains(file), "{text}");
    }
    assert!(!also.contains("pipeline.yaml"), "{text}");
    // The reference typed is the one the variable is read from, so it is still to set.
    let (before, next) = text.split_once("\nNext in ").unwrap();
    assert!(
        before.contains("\nSet before running, as environment variables"),
        "{text}"
    );
    assert!(
        before.ends_with("  TICKETS_API_KEY  (source api_key)\n"),
        "{text}"
    );
    assert!(next.ends_with(" run support\n"), "{text}");
    let command = done.equivalent.expect("the equivalent command is printed");
    assert!(
        command.starts_with("clyote create pipeline support --source tickets"),
        "{command}"
    );
    assert!(command.contains("--destination local"), "{command}");
}

#[cfg(feature = "localfs")]
#[test]
fn the_sources_stand_in_columns_and_a_part_of_a_name_lists_the_ids() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("Source:", &["ticke", "tickets"]),
        ("Destination, or none", &["none"]),
        ("start_date", &["2026-01-01"]),
    ]);
    create(bare(&bundle, &["support"]), &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    let told = script.told.join("\n");
    let list = told
        .split_once("Sources here:\n")
        .expect("the list is told")
        .1;
    let first = list.lines().next().unwrap();
    assert!(
        first.starts_with("  ") && first.len() <= 80 && !first.contains(", "),
        "{told}"
    );
    assert!(
        told.contains("  Ids with `ticke` in the name: tickets."),
        "{told}"
    );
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
    // The command to run again holds the address, not an id that another folder has no file of.
    let command = done
        .equivalent
        .as_deref()
        .expect("the equivalent command is printed");
    assert!(command.contains(&format!("--url {URL}")), "{command}");
    assert!(!command.contains("--source "), "{command}");
    assert!(!text.contains(" run shop"), "{text}");
    // With the command that writes it again with a destination, over the manifest just written.
    let load = text
        .split("To load it, give it a destination:")
        .nth(1)
        .expect("the way to a destination is said");
    for word in [
        "create pipeline shop --source shop",
        "--destination local",
        "--force",
    ] {
        assert!(load.contains(word), "{load}");
    }
    assert!(!load.contains("--url"), "{load}");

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

#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn a_variable_somebody_named_is_asked_for_and_listed_while_it_is_not_set() {
    // Nothing listens on port 1, and with no key the address is not read at all.
    const URL: &str = "https://127.0.0.1:1/v1/orders";
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("(or type skip)", &["skip"]),
        ("Write the files without a sample?", &["y"]),
        ("Destination, or none", &["none"]),
    ]);
    let arguments = [
        "shop",
        "--url",
        URL,
        "--stream",
        "orders",
        "--auth",
        "bearer",
        "--source-secret",
        "api_token=env:UNSET_SHOP_KEY",
    ];
    let done = create(bare(&bundle, &arguments), &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    assert!(
        script
            .asked
            .iter()
            .any(|question| question.starts_with("Put UNSET_SHOP_KEY=... in ")),
        "{:?}",
        script.asked
    );
    let told = script.told.join("\n");
    assert!(
        told.contains("The API was not read, as UNSET_SHOP_KEY is not set."),
        "{told}"
    );
    let lines = fill::to_fill_lines(&done);
    assert!(
        lines.contains("\n  UNSET_SHOP_KEY  (source api_token)\n"),
        "{lines}"
    );
}

#[test]
fn a_literal_given_as_a_secret_is_never_printed_back() {
    let bundle = Bundle::new();
    let args = bare(&bundle, &["support", "--source", "tickets"]);
    let mut source = Block::default();
    let mut destination = Block::default();
    source
        .secrets
        .insert("api_key".to_owned(), json!("sk_live_1"));
    source
        .secrets
        .insert("other".to_owned(), json!("env:OTHER_KEY"));
    destination
        .secrets
        .insert("password".to_owned(), json!("hunter two"));
    let command = so_far(&args, None, &source, &destination);
    for held in [
        "--source-secret api_key=REFERENCE",
        "--source-secret other=env:OTHER_KEY",
        "--destination-secret password=REFERENCE",
    ] {
        assert!(command.contains(held), "{command}");
    }
    assert!(
        !command.contains("sk_live_1") && !command.contains("hunter"),
        "{command}"
    );
}

/// The command printed after the questions, run in another folder, writes the same manifest.
#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn the_command_that_says_the_same_reads_the_same_address() {
    let script = || {
        Script::new(&[
            ("Write the files without a sample?", &["y"]),
            ("Destination, or none", &["none"]),
        ])
    };
    let first = Bundle::new();
    let given = [
        "shop",
        "--url",
        "https://127.0.0.1:1/v1",
        "--stream",
        "orders=/orders",
        "--header",
        "Accept=application/json",
    ];
    let done = create(bare(&first, &given), &mut script(), true)
        .map_err(|p| p[0].text())
        .unwrap();
    let command = done.equivalent.expect("the equivalent command is printed");
    assert!(
        command.contains(" --stream orders=/orders ")
            && command.contains(" --header Accept=application/json "),
        "{command}"
    );

    let second = Bundle::new();
    let argv = command
        .strip_prefix("clyote create pipeline ")
        .expect("the command of this program")
        .replace(
            &first.0.display().to_string(),
            &second.0.display().to_string(),
        );
    // Without `--yes` the one question left, the sample that cannot be read, is asked again.
    let args = Wrapper::parse_from(
        std::iter::once("create").chain(argv.split(' ').filter(|word| *word != "--yes")),
    )
    .args;
    create(args, &mut script(), true)
        .map_err(|p| p[0].text())
        .unwrap();
    let manifest = |bundle: &Bundle| {
        std::fs::read_to_string(bundle.0.join("manifests/shop/manifest.yaml")).unwrap()
    };
    assert_eq!(manifest(&first), manifest(&second));
}

/// The list chosen at the question is in the command, and a credential of a header is not.
#[test]
fn the_command_holds_the_list_chosen_and_no_credential_of_a_header() {
    let bundle = Bundle::new();
    let mut args = bare(
        &bundle,
        &[
            "shop",
            "--url",
            "https://api.example.test/v1/orders",
            "--header",
            "X-Api-Key=made-up-value",
            "--header",
            "X-Trace=Bearer made-up-token",
        ],
    );
    let mut script = Script::new(&[("Which field holds the records", &["items"])]);
    let fields = ["data".to_owned(), "items".to_owned()];
    let chosen = guided::which_list(&mut args, &fields, &mut script)
        .map_err(|p| p[0].text())
        .unwrap();
    assert_eq!(chosen, "items");
    let origin = guided::Origin::Url("https://api.example.test/v1/orders".to_owned());
    let none = Block::default();
    let command = said::so_far(&args, Some(&origin), &none, &none);
    assert!(command.contains(" --records-path items "), "{command}");
    assert!(
        command.contains("--header X-Api-Key=VALUE --header X-Trace=VALUE"),
        "{command}"
    );
    assert!(!command.contains("made-up"), "{command}");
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

#[test]
fn the_destination_question_says_where_a_transform_stage_works() {
    crate::register_for_validation().expect("destinations register");
    let mut script = Script::new(&[("Destination", &["none"])]);
    let chosen = guided::destination(&mut script)
        .map_err(|p| p[0].text())
        .unwrap();
    assert_eq!(chosen, None);
    assert!(
        script
            .told
            .iter()
            .any(|line| line.contains("transform stage") && line.contains("`local`")),
        "{:?}",
        script.told
    );
}

/// A service whose events have an `id` and are read by their time, which a run reads again, and
/// whose zones are read whole. `format` is the format of the cursor.
#[cfg(feature = "localfs")]
fn keyed_events(bundle: &Bundle, format: &str) {
    let start = if format.ends_with('Z') {
        "2026-01-01T00:00:00Z"
    } else {
        "2026-01-01T00:00:00"
    };
    let manifest = format!(
        "api_version: clyote/v1\nkind: manifest\nid: tickets\nversion: 0.1.0\nconfig_schema: {{type: object, additionalProperties: false, properties: {{}}}}\nbase_url: https://api.example.com/v1/\nauth: {{type: none}}\nstreams:\n  - name: quakes\n    path: quakes\n    records_path: [data]\n    primary_key: [id]\n    incremental:\n      cursor_field: time\n      format: \"{format}\"\n      start: \"{start}\"\n      start_param: since\n      inject_into: request_parameter\n    schema: {{type: object, properties: {{id: {{type: string}}, time: {{type: string, format: date-time}}}}}}\n  - name: zones\n    path: zones\n    records_path: [data]\n    schema: {{type: object, properties: {{name: {{type: string}}}}}}\n"
    );
    std::fs::write(bundle.0.join("manifests/tickets/manifest.yaml"), manifest).unwrap();
}

#[cfg(feature = "localfs")]
const ZULU: &str = "%Y-%m-%dT%H:%M:%SZ";

/// The Pipeline `create` wrote into `destination` for `streams`, and what it said.
#[cfg(feature = "localfs")]
fn keyed_into(destination: &str, format: &str, extra: &[&str]) -> (String, String) {
    let bundle = Bundle::new();
    keyed_events(&bundle, format);
    let folder = bundle.0.display();
    let dir = folder.to_string();
    let value = match destination {
        "duckdb" => format!("path={folder}/app.duckdb"),
        _ => format!("path={folder}/data"),
    };
    let mut argv = vec![
        "create",
        "support",
        "--source",
        "tickets",
        "--destination",
        destination,
        "--destination-value",
        &value,
        "--dir",
        &dir,
    ];
    if destination == "local" {
        argv.extend(["--destination-value", "format=parquet"]);
    }
    argv.extend_from_slice(extra);
    let done = create(Wrapper::parse_from(argv).args, &mut Script::new(&[]), false)
        .map_err(|p| p[0].text())
        .unwrap();
    (written(&bundle), told::summary(&done))
}

#[cfg(feature = "localfs")]
#[test]
fn an_incremental_stream_with_a_key_keeps_one_row_for_each() {
    let (pipeline, said) = keyed_into("local", ZULU, &["--stream", "quakes:incremental"]);
    assert!(
        pipeline.contains("  output:\n    write_mode: append_deduped\n"),
        "{pipeline}"
    );
    assert!(
        said.contains(
            "Write mode append_deduped: one row for each primary key; a record read again replaces its row"
        ),
        "{said}"
    );
    // `append` only when asked.
    let (pipeline, said) = keyed_into(
        "local",
        ZULU,
        &["--stream", "quakes:incremental", "--write-mode", "append"],
    );
    assert!(
        pipeline.contains("write_mode: append\n") && !said.contains("Warning"),
        "{pipeline}{said}"
    );
    // A stream read whole has no row to keep.
    let (pipeline, _) = keyed_into("local", ZULU, &["--stream", "quakes"]);
    assert!(pipeline.contains("write_mode: overwrite\n"), "{pipeline}");
}

#[cfg(feature = "localfs")]
#[test]
fn a_stream_with_a_key_says_its_own_write_mode_beside_one_read_whole() {
    let (pipeline, said) = keyed_into(
        "local",
        ZULU,
        &["--stream", "quakes:incremental", "--stream", "zones"],
    );
    assert!(
        pipeline.contains("      sync_mode: incremental\n      write_mode: append_deduped\n"),
        "{pipeline}"
    );
    assert!(
        pipeline.contains("  output:\n    write_mode: append\n"),
        "{pipeline}"
    );
    for line in [
        "Write mode append_deduped for quakes: one row for each primary key",
        "Write mode append for the other streams: each run adds rows",
        "these streams are read in full, so every run adds all their rows again: zones.",
    ] {
        assert!(said.contains(line), "{line}: {said}");
    }
}

#[cfg(all(feature = "localfs", feature = "duckdb"))]
#[test]
fn a_destination_of_one_write_mode_says_why_a_keyed_stream_is_appended() {
    let (pipeline, said) = keyed_into("duckdb", ZULU, &["--stream", "quakes:incremental"]);
    assert!(
        pipeline.contains("write_mode: append_deduped\n"),
        "{pipeline}"
    );
    assert!(!said.contains("Warning"), "{said}");
    let (pipeline, said) = keyed_into(
        "duckdb",
        ZULU,
        &["--stream", "quakes:incremental", "--stream", "zones"],
    );
    assert!(!pipeline.contains("append_deduped"), "{pipeline}");
    assert!(
        said.contains("quakes has a primary key and is appended all the same, because this destination takes one write mode for all streams and zones cannot take append_deduped"),
        "{said}"
    );
}

#[cfg(feature = "localfs")]
#[test]
fn a_cursor_that_cannot_be_ranked_is_appended_and_said() {
    // A time without its zone does not rank against one with it.
    let (pipeline, said) = keyed_into(
        "local",
        "%Y-%m-%dT%H:%M:%S",
        &["--stream", "quakes:incremental"],
    );
    assert!(pipeline.contains("write_mode: append\n"), "{pipeline}");
    assert!(
        said.contains("quakes has a primary key and is appended all the same, because append_deduped cannot keep that key or rank that cursor"),
        "{said}"
    );
}

#[cfg(feature = "localfs")]
#[test]
fn a_person_is_asked_whether_each_run_reads_only_what_is_new() {
    for (answer, mode, flag) in [("", "full_refresh", false), ("new", "incremental", true)] {
        let bundle = Bundle::new();
        let mut script = answering(&[""]);
        script.answers.push((
            "Each run: everything again, or only what is new?",
            vec![answer],
        ));
        let done = create(bare(&bundle, &[]), &mut script, true)
            .map_err(|p| p[0].text())
            .unwrap();
        assert!(
            script
                .asked
                .iter()
                .any(|q| q == "Each run: everything again, or only what is new? [everything again]"),
            "{:?}",
            script.asked
        );
        assert!(
            written(&bundle).contains(&format!("sync_mode: {mode}\n")),
            "{answer}"
        );
        let command = done.equivalent.expect("the equivalent command is printed");
        assert_eq!(command.contains(" --mode incremental"), flag, "{command}");
    }
    // A mode given as a flag is not asked again.
    let bundle = Bundle::new();
    let mut script = answering(&[""]);
    create(
        bare(&bundle, &["--mode", "full_refresh"]),
        &mut script,
        true,
    )
    .map_err(|p| p[0].text())
    .unwrap();
    assert!(
        script.asked.iter().all(|q| !q.starts_with("Each run")),
        "{:?}",
        script.asked
    );
}

#[cfg(feature = "localfs")]
#[test]
fn a_question_takes_words_and_offers_a_near_name() {
    let bundle = Bundle::new();
    let data = format!("{}/data", bundle.0.display());
    let mut script = Script::new(&[("api_key", &["TICKETS_KEY"])]);
    script.answers.push((
        "Destination, or none",
        vec!["local", "loca"], // answered from the end
    ));
    script.answers.push(("start_date", vec!["2026-01-01"]));
    script
        .answers
        .push(("destination format", vec!["parquet", "parqet"]));
    let mut args = bundle.args(&[]);
    args.destination = None;
    args.destination_value = vec![format!("path={data}")];
    create(args, &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    let told = script.told.join("\n");
    assert!(
        told.contains("not a destination of the list. Did you mean local?"),
        "{told}"
    );
    assert!(told.contains("Did you mean parquet?"), "{told}");
    assert!(told.contains("For example: 2026-01-31"), "{told}");
    // The name of the variable alone is the reference to it.
    let text = written(&bundle);
    assert!(text.contains("api_key: env:TICKETS_KEY"), "{text}");
}

#[cfg(all(feature = "localfs", feature = "duckdb"))]
#[test]
fn a_person_is_offered_a_database_file_named_after_the_pipeline() {
    let bundle = Bundle::new();
    let mut script = answering(&[""]);
    let done = create(
        bare(
            &bundle,
            &["support", "--source", "tickets", "--destination", "duckdb"],
        ),
        &mut script,
        true,
    )
    .map_err(|p| p[0].text())
    .unwrap();
    assert!(
        script
            .asked
            .iter()
            .any(|q| q == "destination path (string; required) [support.duckdb]:"),
        "{:?}",
        script.asked
    );
    assert!(written(&bundle).contains("path: support.duckdb"));
    assert!(done.equivalent.is_some());
}

/// A terminal whose input ends at the question that names `at`.
struct Ends {
    at: &'static str,
    script: Script,
}

impl Prompter for Ends {
    fn ask(&mut self, question: &str) -> Option<String> {
        if question.contains(self.at) {
            return None;
        }
        self.script.ask(question)
    }
    fn tell(&mut self, line: &str) {
        self.script.tell(line);
    }
}

#[cfg(feature = "localfs")]
#[test]
fn questions_that_end_early_leave_the_command_with_the_answers_so_far() {
    let bundle = Bundle::new();
    let mut ends = Ends {
        at: "start_date",
        script: Script::new(&[("api_key", &["TICKETS_KEY"])]),
    };
    let mut stepping = Stepping::new(&mut ends);
    let text = refusal(create(bundle.args(&[]), &mut stepping, true));
    assert!(text.contains("input ended"), "{text}");
    let command = stepping.so_far().expect("a command");
    assert!(
        command.starts_with("clyote create pipeline support --source tickets"),
        "{command}"
    );
    assert!(
        command.contains("--source-secret api_key=env:TICKETS_KEY"),
        "{command}"
    );
    assert!(!command.contains("--yes"), "{command}");
    assert!(!bundle.0.join("pipelines").exists());
}

#[cfg(feature = "localfs")]
#[test]
fn a_document_with_no_https_server_asks_the_base_url_of_the_api() {
    let bundle = Bundle::new();
    let file = bundle.0.join("shop.json");
    std::fs::write(
        &file,
        json!({
            "openapi": "3.0.0",
            "info": {"title": "shop", "version": "1"},
            "components": {"securitySchemes": {
                "key": {"type": "apiKey", "in": "header", "name": "X-Key"},
            }},
            "paths": {"/orders": {"get": {"operationId": "listOrders", "responses": {"200": {
                "description": "ok",
                "content": {"application/json": {"schema": {"type": "array", "items": {
                    "type": "object", "properties": {"id": {"type": "string"}},
                }}}},
            }}}}},
        })
        .to_string(),
    )
    .unwrap();
    // With the key unset the API is not asked: nothing leaves this machine.
    let mut script = Script::new(&[
        (
            "Base URL of the API",
            &["http://api.example.com/", "https://api.example.com/v1"],
        ),
        ("then press Enter", &["skip"]),
        ("destination format", &["parquet"]),
    ]);
    let location = file.to_string_lossy().into_owned();
    let args = bare(
        &bundle,
        &[
            "shop",
            "--from-openapi",
            &location,
            "--destination",
            "local",
        ],
    );
    create(args, &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    let manifest = std::fs::read_to_string(bundle.0.join("manifests/shop/manifest.yaml")).unwrap();
    assert!(
        manifest.contains("base_url: https://api.example.com/v1/"),
        "{manifest}"
    );
    assert!(manifest.contains("name: orders"), "{manifest}");
    let told = script.told.join("\n");
    assert!(told.contains("names no https server"), "{told}");
    assert!(
        !told.contains("pagination:") && !told.contains("cursor_sync"),
        "{told}"
    );
}

#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn source_takes_an_address_as_the_question_does() {
    let bundle = Bundle::new();
    let args = bare(
        &bundle,
        &[
            "shop",
            "--source",
            "http://api.example.com/v1/orders",
            "--yes",
        ],
    );
    let text = refusal(create(args, &mut Script::new(&[]), false));
    assert!(
        text.contains("This URL starts with http://, and only https:// is read."),
        "{text}"
    );
    assert!(text.contains("network.insecure_http_hosts"), "{text}");
}

#[cfg(all(
    feature = "localfs",
    feature = "duckdb",
    feature = "bigquery",
    feature = "databricks",
    feature = "sheets"
))]
#[test]
fn streams_unlike_each_other_are_created_into_warehouses_and_spreadsheets() {
    let destinations: [(&str, &[&str], &[&str]); 3] = [
        (
            "bigquery",
            &["project=demo-project", "dataset=analytics", "location=US"],
            &[],
        ),
        (
            "databricks",
            &[
                "host=https://workspace.example.test",
                "warehouse_id=warehouse-1",
                "catalog=main",
                "target_schema=raw",
                "staging_bucket=staging-bucket",
                "staging_prefix=clyote",
            ],
            &["pat_secret=env:DATABRICKS_TOKEN"],
        ),
        ("sheets", &["spreadsheet_id=sheet_1"], &[]),
    ];
    for (destination, values, secrets) in destinations {
        let bundle = Bundle::new();
        std::fs::write(
            bundle.0.join("manifests/tickets/manifest.yaml"),
            UNLIKE_STREAMS,
        )
        .unwrap();
        let dir = bundle.0.to_string_lossy().into_owned();
        let mut argv = vec![
            "create",
            "support",
            "--source",
            "tickets",
            "--source-secret",
            "api_key=env:TICKETS_API_KEY",
            "--destination",
            destination,
            "--stream",
            "users",
            "--stream",
            "groups",
            "--dir",
            &dir,
        ];
        for value in values {
            argv.extend(["--destination-value", value]);
        }
        for secret in secrets {
            argv.extend(["--destination-secret", secret]);
        }
        create(Wrapper::parse_from(argv).args, &mut Script::new(&[]), false)
            .map_err(|p| format!("{destination}: {}", p[0].text()))
            .unwrap();
        let pipeline = written(&bundle);
        // `target_schema:` is a setting of the destination; the key looked for is `schema:`.
        assert!(
            !pipeline
                .lines()
                .any(|line| line.trim_start().starts_with("schema:"))
                && !pipeline.contains("stream_schemas"),
            "{destination}: the manifest declares the columns: {pipeline}"
        );
    }
}

/// A terminal whose person steps back at the first question.
#[derive(Default)]
struct SteppingBack(bool);

impl Prompter for SteppingBack {
    fn ask(&mut self, _: &str) -> Option<String> {
        self.0 = true;
        None
    }
    fn tell(&mut self, _: &str) {}
    fn abandoned(&self) -> bool {
        self.0
    }
}

#[cfg(feature = "localfs")]
#[test]
fn stepping_back_at_the_openapi_question_reads_nothing_from_the_address() {
    let bundle = Bundle::new();
    let mut args = bare(&bundle, &["shop"]);
    args.source = Some("https://api.example.invalid/openapi.json".to_owned());
    let problems = create(args, &mut SteppingBack::default(), true)
        .map(drop)
        .unwrap_err();
    // Reading the address would answer with a refusal of its own.
    assert!(problems.is_empty(), "{}", problems[0].text());
}

/// A scripted terminal that keeps the commands that say the answers so far.
struct Keeping(Script, Vec<String>);

impl Prompter for Keeping {
    fn ask(&mut self, question: &str) -> Option<String> {
        self.0.ask(question)
    }
    fn tell(&mut self, line: &str) {
        self.0.tell(line);
    }
    fn keep(&mut self, command: String) {
        self.1.push(command);
    }
}

#[cfg(feature = "localfs")]
#[test]
fn the_answers_so_far_keep_the_source_values_after_the_destination_question() {
    let bundle = Bundle::new();
    let mut keeping = Keeping(
        Script::new(&[
            ("Destination, or none", &["local"]),
            ("destination format", &["parquet"]),
            ("api_key", &["env:TICKETS_API_KEY"]),
        ]),
        Vec::new(),
    );
    let args = bare(
        &bundle,
        &[
            "support",
            "--source",
            "tickets",
            "--source-value",
            "start_date=2026-01-01",
        ],
    );
    create(args, &mut keeping, true)
        .map(drop)
        .map_err(|problems| problems[0].text())
        .unwrap();
    let after: Vec<&String> = keeping
        .1
        .iter()
        .filter(|command| command.contains("--destination local"))
        .collect();
    assert!(!after.is_empty(), "{:?}", keeping.1);
    for command in after {
        assert!(
            command.contains("--source-value start_date=2026-01-01"),
            "{command}"
        );
    }
}

#[test]
fn a_space_around_a_number_is_not_part_of_it() {
    assert_eq!(typed("integer", " -1").unwrap(), serde_json::json!(-1));
    assert_eq!(typed("number", " 2.5 ").unwrap(), serde_json::json!(2.5));
    // A property the schema does not describe.
    assert_eq!(typed("", " -1").unwrap(), serde_json::json!(-1));
    // A text keeps its spaces.
    assert_eq!(typed("string", " -1").unwrap(), serde_json::json!(" -1"));
    assert_eq!(typed("", " a ").unwrap(), serde_json::json!(" a "));
}

#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn the_question_for_the_header_of_a_key_takes_a_name() {
    const GIVEN: &str = "sk-made-up-1234567890abcdef";
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("authenticate", &["api_key"]),
        ("Header that carries the key", &[GIVEN]),
        ("Write the files without a sample?", &["y"]),
        ("Destination, or none", &["none"]),
    ]);
    // Nothing listens on port 1, so no request leaves the machine.
    let argv = [
        "shop",
        "--url",
        "https://127.0.0.1:1/v1/orders",
        "--stream",
        "orders",
    ];
    let done = create(bare(&bundle, &argv), &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    assert!(
        script
            .told
            .iter()
            .any(|line| line.contains("never the key itself")),
        "{:?}",
        script.told
    );
    let manifest = std::fs::read_to_string(bundle.0.join("manifests/shop/manifest.yaml")).unwrap();
    assert!(manifest.contains("header: X-Api-Key"), "{manifest}");
    for text in script.told.iter().chain(&script.asked).chain([&manifest]) {
        assert!(!text.contains(GIVEN), "{text}");
    }
    assert!(!done.equivalent.unwrap().contains(GIVEN));

    // Given in the option, it is refused and not repeated either.
    let bundle = Bundle::new();
    let mut script = Script::new(&[]);
    let mut argv = argv.to_vec();
    argv.extend(["--auth", "api_key", "--auth-header", GIVEN, "--yes"]);
    let text = refusal(create(bare(&bundle, &argv), &mut script, false));
    assert!(!text.contains(GIVEN), "{text}");
    assert!(!script.told.iter().any(|line| line.contains(GIVEN)));
    assert!(!bundle.0.join("manifests/shop").exists());
}

#[cfg(feature = "localfs")]
#[test]
fn only_what_is_new_replaces_the_rows_of_a_stream_read_in_full() {
    let (pipeline, said) = keyed_into("local", ZULU, &["--mode", "incremental"]);
    assert!(
        pipeline.contains("      sync_mode: full_refresh\n      write_mode: overwrite\n"),
        "{pipeline}"
    );
    assert!(said.contains("Write mode overwrite for zones"), "{said}");
    assert!(!said.contains("each run adds rows"), "{said}");
    assert!(!said.contains("Warning"), "{said}");
}

#[cfg(all(feature = "localfs", feature = "duckdb"))]
#[test]
fn only_what_is_new_takes_the_streams_that_can_where_one_write_mode_is_for_all() {
    let (pipeline, said) = keyed_into("duckdb", ZULU, &["--mode", "incremental"]);
    assert!(!pipeline.contains("zones"), "{pipeline}");
    assert!(
        pipeline.contains("write_mode: append_deduped\n"),
        "{pipeline}"
    );
    for part in [
        "Warning: left out, so that no run adds their rows again: zones.",
        " create pipeline support-full --source tickets --destination duckdb ",
        " --stream zones",
    ] {
        assert!(said.contains(part), "{part}: {said}");
    }
    assert!(!said.contains("--mode"), "{said}");
    // A stream named to be read in full stays.
    let (pipeline, said) = keyed_into(
        "duckdb",
        ZULU,
        &[
            "--mode",
            "incremental",
            "--stream",
            "quakes",
            "--stream",
            "zones:full_refresh",
        ],
    );
    assert!(pipeline.contains("zones"), "{pipeline}");
    assert!(!said.contains("left out"), "{said}");
}

/// `--yes` takes what a question would offer.
#[cfg(all(feature = "localfs", feature = "duckdb"))]
#[test]
fn without_a_terminal_the_database_file_is_named_after_the_pipeline() {
    let bundle = Bundle::new();
    let argv = [
        "support",
        "--source",
        "tickets",
        "--destination",
        "duckdb",
        "--source-secret",
        "api_key=env:TICKETS_API_KEY",
        "--source-value",
        "start_date=2026-01-01",
        "--yes",
    ];
    let done = create(bare(&bundle, &argv), &mut Script::new(&[]), false)
        .map_err(|p| p[0].text())
        .unwrap();
    assert!(written(&bundle).contains("path: support.duckdb\n"));
    assert!(summary(&done).contains("destination path = support.duckdb"));
}

#[test]
fn every_destination_of_files_suggests_a_format() {
    for id in ["local", "gcs", "s3", "azure_blob"] {
        let entry = clyote_core::destinations::catalog_entry(id).unwrap();
        assert_eq!(
            entry.manifest["config_schema"]["properties"]["format"]["examples"][0], "parquet",
            "{id}"
        );
    }
}

#[cfg(feature = "localfs")]
#[test]
fn a_variable_named_in_a_flag_is_listed_while_it_is_not_set() {
    let bundle = Bundle::new();
    let args = bundle.args(&[
        "--source-value",
        "start_date=2026-01-01",
        "--source-secret",
        "api_key=env:UNSET_TICKETS_KEY",
    ]);
    let done = create(args, &mut Script::new(&[]), false)
        .map_err(|p| p[0].text())
        .unwrap();
    let lines = fill::to_fill_lines(&done);
    assert!(
        lines.contains("\n  UNSET_TICKETS_KEY  (source api_key)\n"),
        "{lines}"
    );
}

/// One mistake of a file written by hand is one error, which says what to write.
#[cfg(all(feature = "localfs", feature = "duckdb"))]
#[test]
fn a_wrong_stream_or_write_mode_of_a_database_is_one_error_that_names_it() {
    let bundle = Bundle::new();
    keyed_events(&bundle, ZULU);
    let database = format!("path={}/app.duckdb", bundle.0.display());
    let argv = [
        "support",
        "--source",
        "tickets",
        "--destination",
        "duckdb",
        "--destination-value",
        &database,
        "--stream",
        "zones",
    ];
    create(bare(&bundle, &argv), &mut Script::new(&[]), false)
        .map_err(|p| p[0].text())
        .unwrap();
    let file = bundle.0.join("pipelines/support/pipeline.yaml");
    let good = written(&bundle);
    let errors = |text: String| -> Vec<String> {
        std::fs::write(&file, text).unwrap();
        crate::commands::load_pipeline_for_source(Some(&file))
            .map(drop)
            .expect_err("a refusal")
            .0
            .iter()
            .map(|error| format!("{}: {}", error.code, error.message))
            .collect()
    };
    let unknown = errors(good.replace("name: zones", "name: zone"));
    assert_eq!(unknown.len(), 1, "{unknown:?}");
    assert!(
        unknown[0].starts_with("CLY-STREAM-UNDECLARED"),
        "{unknown:?}"
    );
    let mode = errors(good.replace("write_mode: overwrite", "write_mode: overwite"));
    assert!(
        mode.iter()
            .any(|error| error.contains("append, overwrite, append_deduped or")),
        "{mode:?}"
    );
}

#[cfg(feature = "localfs")]
#[test]
fn a_destination_typed_wrong_names_the_one_it_is_near() {
    let bundle = Bundle::new();
    let arguments = ["support", "--source", "tickets", "--destination", "duckbd"];
    assert_eq!(
        refusal(create(
            bare(&bundle, &arguments),
            &mut Script::new(&[]),
            false
        )),
        "CLY-MANIFEST-NOT-FOUND [destination] No destination has this id: run `clyote list destinations` to see the ids. Did you mean duckdb? at /extract/destination"
    );
}

#[test]
fn a_credential_inside_a_value_is_refused_like_one_at_the_top() {
    let address = "https://me:pw@api.invalid/v1";
    for value in [
        serde_json::json!(address),
        serde_json::json!({ "url": address }),
        serde_json::json!({ "hosts": [{ "url": address }] }),
        serde_json::json!(["https://api.invalid", address]),
    ] {
        let mut block = super::flags::Block::default();
        block.config.insert("server".to_owned(), value.clone());
        assert!(alone::check_addresses(&block).is_err(), "{value}");
        block.config.insert(
            "server".to_owned(),
            serde_json::json!({ "url": "https://api.invalid/v1", "hosts": [1] }),
        );
        assert!(alone::check_addresses(&block).is_ok());
    }
}
