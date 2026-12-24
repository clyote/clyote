use super::*;

fn said(url: &str) -> Option<String> {
    sentence(&url::Url::parse(url).unwrap(), "the connection was refused")
}

#[test]
fn the_sentence_names_the_host_and_a_written_port_and_nothing_else_of_the_url() {
    assert_eq!(
        said("https://user:hunter2@api.example.com:8443/accounts/42?token=abc#part").as_deref(),
        Some("Nothing answers at api.example.com:8443: the connection was refused.")
    );
    assert_eq!(
        said("https://api.example.com:443/v1").as_deref(),
        Some("Nothing answers at api.example.com: the connection was refused.")
    );
    assert_eq!(
        said("http://[::1]:9/").as_deref(),
        Some("Nothing answers at [::1]:9: the connection was refused.")
    );
    assert_eq!(said("file:///tmp/x"), None);
}

#[test]
fn an_answer_takes_no_note_and_the_action_of_the_code_gives_way() {
    note_unanswered(
        &url::Url::parse("https://api.example.com/x").unwrap(),
        "the name was not found",
    );
    let answered = crate::execution::retry::status_diagnostic(503, 2);
    assert_eq!(unanswered_note(Some(&answered)), None);
    assert_eq!(unanswered_note(None), None);
    assert!(
        unanswered_note(Some(&crate::execution::retry::transport_diagnostic(2)))
            .is_some_and(|note| note.starts_with("Nothing answers at "))
    );

    let code = "CLY-EXECUTION-WAIT-EXCEEDS-BUDGET";
    let action = crate::diagnostic_registry::hint(code).unwrap();
    let text = unanswered_action_in(format!("{code}\n  Action: {action}\n"), code);
    assert_eq!(text, format!("{code}\n  Action: {UNANSWERED_ACTION}\n"));
}
