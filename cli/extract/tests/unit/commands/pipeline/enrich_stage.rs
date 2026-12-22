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
        "--enrich-key name",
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
