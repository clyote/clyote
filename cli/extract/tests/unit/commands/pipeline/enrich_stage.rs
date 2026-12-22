use super::*;

/// The options `flags` lacks for what it reads of `streams`, as `build` checks them.
fn required(streams: &[StreamInfo], selected: &[String], flags: &Flags) -> Result<(), Problem> {
    check_required(
        read_of(streams, selected, flags).ok().as_ref(),
        selected,
        flags,
    )
}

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

    let Err(problem) = required(&[stream], &selected, &Flags::default()) else {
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
        let Err(problem) = required(&[stream], &["character".to_owned()], &Flags::default()) else {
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
        let Err(problem) = required(streams, selected, &Flags::default()) else {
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

/// The table of a stage is read by its stage and its name: its declared columns and primary key
/// are what the stage is checked against, and the file says `stage` and `table`.
#[test]
fn the_table_of_a_stage_is_read_with_its_columns_and_its_key() {
    let stream = StreamInfo {
        name: "pokemon".to_owned(),
        schema: Some(json!({"type": "object", "properties": {"url": {"type": "string"}}})),
        primary_key: Vec::new(),
    };
    let flags = |stream: &str, column: &str| Flags {
        stream: Some(stream.to_owned()),
        stage_tables: vec![StageTable {
            stage: "first".to_owned(),
            table: "clean".to_owned(),
            schema: Some(json!({"type": "object", "properties": {
                "name": {"type": "string"}, "size": {"type": "integer"},
            }})),
            primary_key: vec!["name".to_owned()],
        }],
        input: Some(format!("text:{column}")),
        model: Some("p/l/n".to_owned()),
        max_tokens: Some(10),
        ..Flags::default()
    };
    let build_with = |flags: &Flags| {
        build(
            "raw",
            std::path::Path::new("."),
            std::slice::from_ref(&stream),
            &["pokemon".to_owned()],
            flags,
        )
    };

    for given in ["first:clean", "first--clean:clean"] {
        let built = build_with(&flags(given, "name"))
            .unwrap_or_else(|problem| panic!("{}", problem.message));
        assert_eq!(
            built.fields[0],
            (
                "input".to_owned(),
                json!({"stage": "first", "table": "clean"})
            ),
            "{given}"
        );
        let (_, outputs) = built
            .fields
            .iter()
            .find(|(key, _)| key == "outputs")
            .expect("the outputs");
        assert_eq!(outputs["clean_enriched"]["primary_key"], json!(["name"]));
    }

    let Err(problem) = build_with(&flags("first:clean", "size")) else {
        panic!("a column that is no string is refused");
    };
    assert!(
        problem.message.contains("table \"first:clean\""),
        "{}",
        problem.message
    );
    for (wrong, code) in [
        ("first:other", "CLY-STAGE-INPUT-INVALID"),
        ("second:clean", "CLY-STAGE-INPUT-ELSEWHERE"),
        ("clean", "CLY-STAGE-INPUT-INVALID"),
    ] {
        let Err(problem) = build_with(&flags(wrong, "name")) else {
            panic!("{wrong} is refused");
        };
        assert_eq!(problem.code, code, "{wrong}");
        assert!(
            problem.message.contains("first:clean"),
            "{wrong}: {}",
            problem.message
        );
    }
}
