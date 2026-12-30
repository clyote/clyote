use super::*;

fn document(name: &str, text: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("stages-{name}-{}.yaml", Uuid::new_v4()));
    std::fs::write(
        &path,
        format!("api_version: clyote/v1\nkind: pipeline\nid: items\n{text}"),
    )
    .unwrap();
    path
}

/// Write `text` to `path` as an executable, through a shell of its own: a child that another test
/// thread forks while this process holds the file open for writing would make executing it fail
/// with "text file busy".
#[cfg(unix)]
fn write_executable(path: &Path, text: &str) {
    use std::io::Write as _;
    let mut writer = std::process::Command::new("/bin/sh")
        .args(["-c", r#"cat > "$1" && chmod 755 "$1""#, "sh"])
        .arg(path)
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = writer.stdin.take().unwrap();
    input.write_all(text.as_bytes()).unwrap();
    drop(input);
    assert!(writer.wait().unwrap().success(), "{}", path.display());
}

#[test]
fn a_service_checks_no_stage_it_will_not_run_and_names_each() {
    let path = document(
        "served",
        "enrich:\n  later: {input: {stream: items}}\n  own-entry: {serve: true}\n",
    );

    let left = check_served(&path, &["own-entry".to_owned()]);

    assert_eq!(left, Ok(vec!["later".to_owned()]));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn only_a_pipeline_with_a_stage_has_stages() {
    assert!(has_stages(&json!({"transform": {"a": {}}})));
    assert!(has_stages(&json!({"enrich": {"b": {}}})));
    assert!(!has_stages(&json!({"streams": [{"name": "items"}]})));
}

#[test]
fn a_ceiling_over_estimated_tokens_says_about() {
    let line = |provider: &str| {
        let block = json!({
            "budget": {"max_tokens": 1000},
            "model": {"provider": provider, "pricing": {"input_text": 1.0, "output": 2.0}},
        });
        (kind::of(Tool::Enrich).ceiling)(&block)
            .expect("an enrich stage has a ceiling")
            .line()
    };

    assert!(line("vertex").starts_with("At most 1000 tokens"));
    assert!(line("chat_completions").starts_with("About 1000 tokens"));
    assert!(line("chat_completions").contains("may pass the limit"));
}

#[test]
fn only_an_ollama_model_on_this_machine_with_no_price_says_no_cost() {
    let line = |model: Value| {
        let block = json!({"budget": {"max_tokens": 1000}, "model": model});
        (kind::of(Tool::Enrich).ceiling)(&block)
            .expect("an enrich stage has a ceiling")
            .line()
    };

    assert!(line(json!({"provider": "ollama", "name": "qwen2.5:7b"})).contains("local, no cost"));
    for model in [
        json!({"provider": "ollama", "name": "qwen2.5:7b", "endpoint": "http://ollama:11434"}),
        json!({"provider": "ollama", "name": "example:7b-cloud"}),
        json!({"provider": "chat_completions", "name": "a", "endpoint": "http://127.0.0.1:1/v1"}),
    ] {
        assert!(!line(model.clone()).contains("local, no cost"), "{model}");
    }
}

/// Every line of a run, on either stream, in the order a terminal shows them.
#[cfg(unix)]
#[derive(Default)]
struct Terminal(Vec<String>);

#[cfg(unix)]
impl Console for Terminal {
    fn out(&mut self, line: &str) {
        self.0.push(line.to_owned());
    }

    fn err(&mut self, line: &str) {
        self.0.push(line.to_owned());
    }

    fn err_raw(&mut self, text: &str) {
        self.0.push(text.to_owned());
    }
}

/// The end of a run of `orders` whose extraction succeeded and whose transform stage is the
/// program `transform`; an enrich stage waits after it when `enrich` says so.
#[cfg(unix)]
fn ended(transform: &Path, enrich: bool) -> (u8, Vec<String>) {
    use crate::commands::run::{Summary, hosted_run_args};
    use clyote_runtime::companion::LocationSource;

    let step = |id: &str, tool| Step {
        id: id.to_owned(),
        tool,
        after: Vec::new(),
    };
    let mut steps = vec![step("species", Tool::Transform)];
    if enrich {
        steps.push(step("notes", Tool::Enrich));
    }
    let stages = Stages {
        steps,
        served: BTreeSet::new(),
        in_place: false,
    };
    let mut args = hosted_run_args("orders".into(), "key".to_owned(), Default::default());
    args.json = false;
    args.serve_stages = false;
    let telemetry = crate::commands::telemetry::Telemetry::disabled();
    let host = RunHost {
        cancellation: &clyote_core::execution::NeverCancelled,
        telemetry: &telemetry,
        pipeline_pin: None,
        runs_sharing: 1,
        request_observer: None,
        process_context: false,
        service: None,
    };
    let programs = [(
        "species".to_owned(),
        Located {
            path: transform.to_owned(),
            source: LocationSource::Beside,
        },
    )];
    let extracted = Extracted {
        key: "key".to_owned(),
        alone: false,
        value: None,
        tail: Tail {
            summary: Some(Summary {
                rows: [(
                    "items".to_owned(),
                    clyote_runtime::result::StreamCount {
                        records: 2,
                        ..Default::default()
                    },
                )]
                .into(),
                since: Default::default(),
                elapsed: Duration::from_secs(1),
                destination: ("local".to_owned(), "/data".to_owned()),
            }),
            warnings: vec!["Warning: the response said there is more.".to_owned()],
            query: None,
            #[cfg(feature = "otel")]
            run_span: None,
        },
        started: Instant::now()
            .checked_sub(Duration::from_secs(60))
            .expect("a clock that has run for a minute"),
    };
    let mut terminal = Terminal::default();
    let code = finish(&stages, &args, &programs, extracted, &mut terminal, &host);
    let mut lines = terminal.0;
    // The time is that of the whole run, not of its extraction, so its tenths vary.
    for line in &mut lines {
        if let Some((time, rest)) = line.split_once(" s. ")
            && time.starts_with("Finished in 60.")
        {
            *line = format!("Finished in 60.0 s. {rest}");
        }
    }
    (code, lines)
}

#[cfg(unix)]
#[test]
fn a_run_with_stages_ends_once_after_the_last_stage_line_with_what_comes_next() {
    let succeeds = std::env::temp_dir().join(format!("stage-{}", Uuid::new_v4()));
    write_executable(
        &succeeds,
        "#!/bin/sh\necho '{\"status\":\"succeeded\",\"outputs\":[{\"records\":2}]}'\n",
    );

    let (code, lines) = ended(&succeeds, true);
    assert_eq!(code, EXIT_SUCCESS);
    assert_eq!(
        lines,
        [
            "Stage species (transform): succeeded, tables written with 2 row(s) in all.",
            "Not run: enrich stage notes calls a model, which costs money. See the calls and the cost with `clyote run pipeline orders.notes --plan`, then run with --with-enrich.",
            "  items: 2 rows",
            "Finished in 60.0 s. Destination: local /data.",
            "Next: clyote run pipeline orders --plan",
            "Warning: the response said there is more.",
        ]
    );

    let (code, lines) = ended(&succeeds, false);
    assert_eq!(code, EXIT_SUCCESS);
    // The tables are listed by `query` where it is installed, else the rows shown by `export`. A
    // build with no local directory destination has neither, so it names `status`.
    let next = if !cfg!(feature = "localfs") {
        "Next: clyote status pipeline orders"
    } else if clyote_runtime::companion::installed(&clyote_runtime::companion::TRANSFORM).is_ok() {
        "Next: clyote query pipeline orders"
    } else {
        "Next: clyote export pipeline orders --limit 10"
    };
    assert_eq!(lines[3], next, "{lines:?}");

    // A failed stage comes before a waiting one.
    let (code, lines) = ended(Path::new("/bin/false"), true);
    assert_eq!(code, EXIT_RUN_FAILED);
    assert_eq!(
        lines[lines.len() - 2],
        "Next: clyote run pipeline orders.species",
        "{lines:?}"
    );

    // A stage whose destination has data folders says once where it wrote.
    write_executable(
        &succeeds,
        "#!/bin/sh\necho '{\"status\":\"succeeded\",\"outputs\":[{\"records\":2}],\"table_folders\":{\"species\":\"/data/transformed/shop/species\",\"kinds\":\"/data/transformed/shop/kinds\"}}'\n",
    );
    let (_, lines) = ended(&succeeds, false);
    assert_eq!(
        lines[0],
        "Stage species (transform): succeeded, 2 row(s) written to /data/transformed/shop/."
    );
    std::fs::remove_file(succeeds).unwrap();
}

/// A stage that waits for a taxonomy and has written nothing: what reads it is not run, and says
/// that it waits, so no missing input is reported as a failure.
#[cfg(unix)]
#[test]
fn a_stage_that_reads_a_waiting_stage_waits_with_it() {
    use crate::commands::run::hosted_run_args;
    use clyote_runtime::companion::LocationSource;

    let blocked = std::env::temp_dir().join(format!("stage-{}", Uuid::new_v4()));
    write_executable(
        &blocked,
        "#!/bin/sh\necho '{\"status\":\"waiting_for_taxonomy\",\"outputs\":[],\"outputs_written\":false,\"waiting_operations\":[\"kind\"]}'\n",
    );
    let step = |id: &str, tool, after: &[&str]| Step {
        id: id.to_owned(),
        tool,
        after: after.iter().map(|id| (*id).to_owned()).collect(),
    };
    let stages = Stages {
        steps: vec![
            step("notes", Tool::Enrich, &[]),
            step("summary", Tool::Transform, &["notes"]),
            step("report", Tool::Transform, &["summary"]),
        ],
        served: BTreeSet::new(),
        in_place: true,
    };
    let mut args = hosted_run_args("orders".into(), "key".to_owned(), Default::default());
    args.json = false;
    args.serve_stages = false;
    args.with_enrich = true;
    let telemetry = crate::commands::telemetry::Telemetry::disabled();
    let host = RunHost {
        cancellation: &clyote_core::execution::NeverCancelled,
        telemetry: &telemetry,
        pipeline_pin: None,
        runs_sharing: 1,
        request_observer: None,
        process_context: false,
        service: None,
    };
    let located = |path: &Path| Located {
        path: path.to_owned(),
        source: LocationSource::Beside,
    };
    // The two that read it would fail if they ran.
    let programs = [
        ("notes".to_owned(), located(&blocked)),
        ("summary".to_owned(), located(Path::new("/bin/false"))),
        ("report".to_owned(), located(Path::new("/bin/false"))),
    ];
    let mut terminal = Terminal::default();
    let outcome = apply(&stages, &args, &programs, "key", &mut terminal, &host);

    assert_eq!(outcome.exit, EXIT_SUCCESS, "{:?}", terminal.0);
    let statuses: Vec<&str> = outcome
        .entries
        .iter()
        .filter_map(|entry| entry["status"].as_str())
        .collect();
    assert_eq!(statuses, ["waiting_for_taxonomy", "waiting", "waiting"]);
    assert_eq!(
        terminal.0,
        [
            "Stage notes (enrich): waiting for a taxonomy: kind. Nothing was read or written.".to_owned(),
            format!(
                "Stage notes needs approved labels for kind: {CLI} enrich propose taxonomy pipeline orders.notes --operation kind (it ends with the approve command)."
            ),
            "Stage summary (transform): not run: it reads stage notes, which waits for a taxonomy and has written nothing yet.".to_owned(),
            "Stage report (transform): not run: it reads stage summary, which waits for a taxonomy and has written nothing yet.".to_owned(),
        ]
    );
    std::fs::remove_file(blocked).unwrap();
}

/// At a terminal the lines for people come from the parent: a child's events are not printed as
/// JSON between them.
#[test]
fn a_child_event_reaches_a_person_as_words_or_not_at_all() {
    let said = |line: &str| for_a_person(line);

    assert_eq!(
        said(r#"{"severity":"INFO","event":"clyote_enrich_started","message":"x"}"#),
        None
    );
    assert_eq!(
        said(r#"{"severity":"WARNING","event":"clyote_enrich_warning","reason":"no prices"}"#)
            .map(|line| line.contains("enrich warning: no prices") && !line.contains('{')),
        Some(true)
    );
    assert_eq!(said("plain text"), Some("plain text".to_owned()));
    // How a table of the stage went is what the parent's own line says.
    assert_eq!(
        said(
            r#"{"severity":"INFO","message":"clyote_run_progress","stream":"pokemon","records":826}"#
        ),
        None
    );
    assert_eq!(
        said("transform output pokemon: committed by run 0b7c"),
        None
    );
    assert_eq!(
        said("transform output pokemon: already committed by run 0b7c"),
        None
    );
    assert_eq!(
        said("enrich output pokemon_enriched: committed by run 0b7c"),
        None
    );
    let failed = "transform output pokemon: run 0b7c did not start: storage_failed";
    assert_eq!(said(failed), Some(failed.to_owned()));
}

#[test]
fn a_stage_without_its_taxonomy_file_names_the_propose_command() {
    let path = document(
        "labels",
        "enrich:\n  tag:\n    outputs:\n      t:\n        operations:\n          topic: {kind: classification, taxonomy: {file: no-such-labels.yaml}}\n          note: {kind: summary}\n",
    );

    let said = label_steps_of(&path, "tag");

    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("needs approved labels for topic")
            && said[0].contains("enrich propose taxonomy ")
            && said[0].contains(".tag --operation topic"),
        "{said:?}"
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn a_cost_without_a_price_list_is_not_shown_as_zero() {
    let answer = json!({
        "status": "succeeded",
        "provider_calls": 3,
        "cost_usd": 0.0,
        "cost_unknown": true,
    });

    let said = summary(&answer);

    assert!(
        said.ends_with(" 3 model call(s), cost unknown: no model.pricing.") && !said.contains('$'),
        "{said}"
    );
}
