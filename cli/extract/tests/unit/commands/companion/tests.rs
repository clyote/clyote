use super::*;

#[test]
fn an_option_before_the_word_is_refused_naming_the_command_and_the_fix() {
    for (word, command) in [
        ("transform", "clyote transform"),
        ("enrich", "clyote enrich"),
        ("ops", "clyote ops"),
        ("mcp", "clyote mcp"),
    ] {
        let message = options_before_message(word);
        assert_eq!(
            message,
            format!(
                "options written before `{word}` are not passed to {command}; write them after the word, as in `clyote {word} --json`"
            )
        );
    }
}

#[test]
fn every_forwarded_word_names_its_own_command_and_executable() {
    for (word, tool) in FORWARDED {
        assert_eq!(tool.name, format!("clyote-{word}"));
        assert_eq!(tool.command, format!("clyote {word}"));
    }
}

#[test]
fn the_refusal_of_an_option_before_the_word_is_a_usage_error() {
    assert_eq!(
        options_before("transform", false),
        ExitCode::from(EXIT_USAGE)
    );
    assert_eq!(options_before("mcp", true), ExitCode::from(EXIT_USAGE));
}
