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
        "--enrich-key COLUMN",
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

/// The example reads the column that says something and takes the column that looks like a key.
#[test]
fn the_example_reads_a_text_without_a_format_and_keys_on_id() {
    let stream = StreamInfo {
        name: "characters".to_owned(),
        schema: Some(json!({
            "type": "object",
            "properties": {
                "created": {"type": "string", "format": "date-time"},
                "gender": {"type": "string"},
                "id": {"type": "integer"},
                "name": {"type": "string"},
            },
        })),
        primary_key: Vec::new(),
    };

    let Err(problem) = check_required(&[stream], &["characters".to_owned()], &Flags::default())
    else {
        panic!("every option is missing");
    };

    assert!(
        problem.message.contains("--enrich-input text:name ")
            && problem.message.ends_with("--enrich-key id"),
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
