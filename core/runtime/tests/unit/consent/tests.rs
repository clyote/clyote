use super::{Answer, Expect, answer_on, refusal};
use crate::exit::{EXIT_NOT_STARTED, EXIT_USAGE};

fn asked(terminal: bool, typed: &str, expect: Expect<'_>) -> (Answer, String) {
    let mut shown = Vec::new();
    let answer = answer_on(
        terminal,
        &mut typed.as_bytes(),
        &mut shown,
        "Remove it?",
        expect,
    );
    (answer, String::from_utf8(shown).unwrap())
}

#[test]
fn only_yes_agrees() {
    for typed in ["y\n", "YES\n"] {
        assert_eq!(asked(true, typed, Expect::Yes).0, Answer::Agreed, "{typed}");
    }
    for typed in ["\n", "", "n\n", "yess\n"] {
        assert_eq!(
            asked(true, typed, Expect::Yes).0,
            Answer::Declined,
            "{typed}"
        );
    }
    assert_eq!(asked(true, "y\n", Expect::Yes).1, "Remove it? [y/N] ");
}

#[test]
fn a_word_agrees_only_when_it_is_typed_back() {
    let expect = Expect::Word("orders");
    assert_eq!(asked(true, "orders\n", expect).0, Answer::Agreed);
    assert_eq!(asked(true, "y\n", expect).0, Answer::Declined);
    assert_eq!(asked(true, "orders\n", expect).1, "Remove it? ");
}

#[test]
fn without_a_terminal_nothing_is_asked() {
    let (answer, shown) = asked(false, "y\n", Expect::Yes);
    assert_eq!(answer, Answer::NoTerminal);
    assert!(shown.is_empty());
}

#[test]
fn a_refusal_is_json_when_json_was_asked_for() {
    let (line, code) = refusal(Answer::NoTerminal, "ops clean", true);
    assert_eq!(code, EXIT_USAGE);
    let value: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(value["error"], "usage");
    assert!(
        value["message"].as_str().unwrap().contains("--yes"),
        "{line}"
    );

    let (line, code) = refusal(Answer::NoTerminal, "ops clean", false);
    assert_eq!(code, EXIT_USAGE);
    assert!(
        line.starts_with("error: `clyote ops clean` asks first"),
        "{line}"
    );

    let (line, code) = refusal(Answer::Declined, "remove", false);
    assert_eq!(
        (line.as_str(), code),
        ("Nothing was changed.", EXIT_NOT_STARTED)
    );
}
