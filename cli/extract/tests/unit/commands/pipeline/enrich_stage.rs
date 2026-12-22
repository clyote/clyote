use super::*;

/// Every option that is missing is named in one refusal, with a line that gives them.
#[test]
fn all_the_missing_options_are_named_at_once() {
    let stream = StreamInfo {
        name: "pokemon".to_owned(),
        schema: Some(json!({
            "type": "object",
            "properties": {"name": {"type": "string"}, "url": {"type": "string"}},
        })),
        primary_key: Vec::new(),
    };
    let selected = ["pokemon".to_owned()];

    let Err(problem) = check_required(&[stream], &selected, &Flags::default()) else {
        panic!("every option is missing");
    };

    assert_eq!(problem.code, "CLY-PIPELINE-ADD-REFUSED");
    for part in [
        "--enrich-input text:COLUMN",
        "--enrich-model PROJECT/LOCATION/NAME",
        "--enrich-max-tokens N",
        "--enrich-key COLUMN",
        "For example, add: --enrich-input text:name --enrich-model my-project/",
        "--enrich-max-tokens 1000000 --enrich-key COLUMN",
    ] {
        assert!(
            problem.message.contains(part),
            "{part}: {}",
            problem.message
        );
    }
    assert!(
        !problem.message.contains("--stream NAME"),
        "{}",
        problem.message
    );
}

/// The columns of an enrich table are computed, so the stage written declares none.
#[test]
fn the_stage_written_declares_no_output_schema() {
    let stream = StreamInfo {
        name: "pokemon".to_owned(),
        schema: Some(json!({
            "type": "object",
            "properties": {"name": {"type": "string"}},
        })),
        primary_key: vec![vec!["name".to_owned()]],
    };
    let flags = Flags {
        input: Some("text:name".to_owned()),
        model: Some("p/l/n".to_owned()),
        max_tokens: Some(10),
        ..Flags::default()
    };

    let built = build(
        "pokemon",
        std::path::Path::new("."),
        &[stream],
        &["pokemon".to_owned()],
        &flags,
    )
    .unwrap_or_else(|problem| panic!("{}", problem.message));

    let (_, outputs) = built
        .fields
        .iter()
        .find(|(key, _)| key == "outputs")
        .expect("the outputs");
    let output = &outputs["pokemon_enriched"];
    assert!(output.get("operations").is_some(), "{output}");
    assert!(output.get("schema").is_none(), "{output}");
}

/// The example is one a person could run: the key is an identifier and the text is prose, not the
/// first column of the alphabet.
#[test]
fn the_example_names_an_id_as_the_key_and_prose_as_the_text() {
    let date = json!({"type": "string", "format": "date-time"});
    let text = json!({"type": "string"});
    for (properties, input, key) in [
        (
            json!({"created": date, "gender": text, "id": {"type": "integer"}, "name": text}),
            "name",
            "id",
        ),
        (
            json!({"created": date, "gender": text, "userId": text}),
            "gender",
            "userId",
        ),
        (json!({"created": date}), "COLUMN", "COLUMN"),
    ] {
        let stream = StreamInfo {
            name: "character".to_owned(),
            schema: Some(json!({"type": "object", "properties": properties})),
            primary_key: Vec::new(),
        };
        let Err(problem) = check_required(&[stream], &["character".to_owned()], &Flags::default())
        else {
            panic!("every option is missing");
        };
        let example = problem.message.split("add: ").nth(1).expect("an example");
        assert!(
            example.starts_with(&format!("--enrich-input text:{input} "))
                && example.ends_with(&format!(" --enrich-key {key}")),
            "{example}"
        );
    }
}

/// The names of streams and columns come from the source, so an example that a person pastes
/// quotes them for the shell.
#[test]
fn the_example_quotes_the_names_the_source_gave() {
    let text = json!({"type": "string"});
    let stream = |name: &str| StreamInfo {
        name: name.to_owned(),
        schema: Some(json!({"type": "object", "properties": {
            "first name; rm": text, "user's id": text,
        }})),
        primary_key: Vec::new(),
    };
    let example = |streams: &[StreamInfo], selected: &[String]| {
        let Err(problem) = check_required(streams, selected, &Flags::default()) else {
            panic!("every option is missing");
        };
        let (_, example) = problem.message.split_once("add: ").expect("an example");
        example.to_owned()
    };

    let one = example(&[stream("list")], &["list".to_owned()]);
    assert!(
        one.starts_with("--enrich-input 'text:first name; rm' "),
        "{one}"
    );
    assert!(one.ends_with(r"--enrich-key 'user'\''s id'"), "{one}");

    let selected = ["my list".to_owned(), "other".to_owned()];
    let several = example(&[stream("my list"), stream("other")], &selected);
    assert!(several.starts_with("--stream 'my list' "), "{several}");
}
