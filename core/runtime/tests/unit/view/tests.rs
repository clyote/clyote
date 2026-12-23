use serde_json::json;

use super::{Asked, LogFormat, Tone, chooses_people, code_text, line_of, paint};

#[test]
fn auto_is_for_people_only_at_a_terminal_of_a_command_that_has_a_view() {
    let asked = Asked {
        has_view: true,
        ..Asked::default()
    };
    assert!(chooses_people(asked, true));
    assert!(!chooses_people(asked, false));
    for asked in [
        Asked::default(),
        Asked {
            json: true,
            ..asked
        },
        Asked {
            level_named: true,
            ..asked
        },
        Asked {
            format: LogFormat::Json,
            ..asked
        },
    ] {
        assert!(!chooses_people(asked, true), "{asked:?}");
    }
    let named = Asked {
        format: LogFormat::Human,
        ..Asked::default()
    };
    assert!(chooses_people(named, false));
}

#[test]
fn progress_and_warnings_are_lines_and_what_the_command_says_is_not() {
    let progress = json!({
        "severity": "INFO",
        "event": "clyote_run_progress",
        "stream": "items",
        "records": 200,
        "pages": 1,
        "elapsed_seconds": 3,
    });
    assert_eq!(
        line_of(&progress).unwrap(),
        "  items: 200 records, 1 page, 3 s"
    );
    let warning = json!({
        "severity": "WARNING",
        "event": "clyote_events_publication",
        "reason": "no_topic",
    });
    assert_eq!(
        line_of(&warning).unwrap(),
        "Warning: events publication: no_topic"
    );
    for quiet in [
        json!({"severity": "ERROR", "event": "clyote_run_terminal"}),
        json!({"severity": "INFO", "event": "clyote_run_lifecycle"}),
        json!({"severity": "INFO", "event": "clyote_events_publication"}),
    ] {
        assert_eq!(line_of(&quiet), None, "{quiet}");
    }
}

#[test]
fn a_stop_at_a_limit_says_which_limit_and_what_to_raise() {
    let refused = json!({
        "severity": "ERROR",
        "message": "clyote_run_budget_refused",
        "code": "CLY-RUN-BUDGET",
        "limit": "pages",
        "remedy": "The run reached limits.max_pages (100). Raise limits.max_pages",
    });
    assert_eq!(
        line_of(&refused).unwrap(),
        "Error: run budget refused: CLY-RUN-BUDGET\n  What to do: The run reached limits.max_pages (100). Raise limits.max_pages"
    );
}

#[test]
fn a_failure_says_the_cause_then_what_to_do_then_the_code() {
    let text = code_text("CLY-STATE-RESET-SCOPE-INVALID");
    let at = |part: &str| text.find(part).unwrap_or_else(|| panic!("{part}: {text}"));
    assert!(at("error:") < at("What to do:"));
    assert!(at("What to do:") < at("Code: CLY-STATE-RESET-SCOPE-INVALID"));
    assert_eq!(code_text("not_registered"), "error: not_registered\n");
}

#[test]
fn colour_repeats_a_word_and_never_replaces_it() {
    assert_eq!(paint("succeeded", Tone::Success, false), "succeeded");
    assert_eq!(paint("error:", Tone::Error, true), "\x1b[31merror:\x1b[0m");
}
