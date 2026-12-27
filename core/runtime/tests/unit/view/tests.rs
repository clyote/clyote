use serde_json::json;

use super::{
    Asked, LogFormat, Look, Tone, View, asked_by, chooses, code_text, error_text, line_of,
    log_text, look_of, paint, skipped_text, step_text, ticked, with_format,
};

const PLAIN: Look = Look {
    colour: false,
    rich: false,
    utf8: true,
};

const COLOUR: Look = Look {
    colour: true,
    rich: true,
    utf8: true,
};

#[test]
fn a_person_at_a_terminal_reads_steps_or_the_log_lines_of_a_named_level() {
    let steps = Asked {
        has_view: true,
        ..Asked::default()
    };
    assert_eq!(chooses(steps, true), View::Steps);
    let named = Asked {
        level_named: true,
        ..steps
    };
    assert_eq!(chooses(named, true), View::Logs);
    let human = Asked {
        format: LogFormat::Human,
        ..Asked::default()
    };
    assert_eq!(chooses(human, true), View::Logs);
    // Without a terminal, or beside `--json`, `human` keeps the short lines it gave.
    assert_eq!(chooses(human, false), View::Short);
    assert_eq!(
        chooses(
            Asked {
                json: true,
                ..human
            },
            true
        ),
        View::Short
    );
}

#[test]
fn a_pipe_json_and_log_format_json_keep_the_bytes_a_program_reads() {
    let views = [false, true].map(|level_named| Asked {
        has_view: true,
        level_named,
        ..Asked::default()
    });
    for asked in views {
        assert_eq!(chooses(asked, false), View::Program, "{asked:?}");
        let json = Asked {
            json: true,
            ..asked
        };
        assert_eq!(chooses(json, true), View::Program, "{json:?}");
        let lines = Asked {
            format: LogFormat::Json,
            ..asked
        };
        assert_eq!(chooses(lines, true), View::Program, "{lines:?}");
    }
    assert_eq!(chooses(Asked::default(), true), View::Program);
}

#[test]
fn a_finished_step_is_a_mark_a_label_the_value_and_dim_details() {
    assert_eq!(
        step_text("Pagination", "next_url", "(1 request)", PLAIN),
        "  ✓ Pagination   next_url (1 request)"
    );
    assert_eq!(
        step_text("Records", "under results", "", PLAIN),
        "  ✓ Records      under results"
    );
    let ascii = Look {
        utf8: false,
        ..PLAIN
    };
    assert_eq!(
        step_text("Wrote", "a.yaml", "", ascii),
        "  ok Wrote        a.yaml"
    );
    assert_eq!(
        step_text("Wrote", "a.yaml", "(draft)", COLOUR),
        "  \x1b[38;5;98m✓\x1b[0m Wrote        a.yaml \x1b[2m(draft)\x1b[0m"
    );
    assert_eq!(
        skipped_text("Pagination", "not detected", "", PLAIN),
        "  - Pagination   not detected"
    );
}

#[test]
fn colour_and_marks_follow_the_terminal_and_the_environment() {
    let with = |set: &'static [(&'static str, &'static str)], terminal| {
        look_of(terminal, |name| {
            set.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
        })
    };
    let rich = with(&[("TERM", "xterm-256color"), ("LANG", "C.UTF-8")], true);
    assert_eq!(rich, COLOUR);
    assert!(!with(&[("TERM", "xterm")], true).rich);
    assert!(!with(&[("TERM", "dumb")], true).colour);
    assert!(!with(&[("NO_COLOR", "1")], true).colour);
    assert!(with(&[("NO_COLOR", "")], true).colour);
    assert!(!with(&[("TERM", "xterm")], false).colour);
    assert!(!with(&[("LANG", "en_US.UTF-8"), ("LC_ALL", "C")], true).utf8);
    let sixteen = Look {
        rich: false,
        ..COLOUR
    };
    assert_eq!(paint("✓", Tone::Success, sixteen), "\x1b[35m✓\x1b[0m");
    assert_eq!(
        paint("Warning:", Tone::Warning, COLOUR),
        "\x1b[1mWarning:\x1b[0m"
    );
}

#[test]
fn an_error_begins_with_its_mark_for_a_person() {
    assert_eq!(error_text(true, PLAIN), "✗ error:");
    assert_eq!(error_text(false, PLAIN), "error:");
    let ascii = Look {
        utf8: false,
        ..PLAIN
    };
    assert_eq!(error_text(true, ascii), "error:");
}

#[test]
fn a_log_line_is_the_time_the_level_the_event_and_its_fields() {
    let hash = "0123456789abcdef".repeat(4);
    let event = json!({
        "severity": "INFO",
        "level": "INFO",
        "event": "clyote_run_lifecycle",
        "message": "run orders succeeded",
        "pipeline_id": "orders",
        "records": 3,
        "digest": format!("sha256:{hash}"),
        "note": "two words",
        "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
        "absent": null,
    });
    assert_eq!(
        log_text(&event, "14:02:11", false, PLAIN),
        "14:02:11 [INFO] run_lifecycle   digest=sha256:01234567... note=\"two words\" pipeline_id=orders records=3"
    );
    let whole = log_text(&event, "14:02:11", true, PLAIN);
    assert!(whole.contains("clyote_run_lifecycle"), "{whole}");
    assert!(whole.contains(&format!("sha256:{hash}")), "{whole}");
    assert!(whole.contains("trace_id="), "{whole}");
    for (severity, tag) in [
        ("ERROR", "[ERROR]"),
        ("WARNING", "[WARN]"),
        ("DEBUG", "[DEBUG]"),
    ] {
        let line = log_text(
            &json!({"severity": severity, "event": "x"}),
            "t",
            false,
            PLAIN,
        );
        assert_eq!(line, format!("t {tag} x"));
    }
}

#[test]
fn a_log_line_holds_nothing_the_json_line_does_not() {
    // The event is redacted before either form is written: the log line is written from it.
    let event = json!({
        "severity": "ERROR",
        "event": "clyote_run_terminal",
        "reason": "[REDACTED]",
    });
    let line = log_text(&event, "t", true, PLAIN);
    assert_eq!(line, "t [ERROR] clyote_run_terminal   reason=[REDACTED]");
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
    assert_eq!(paint("succeeded", Tone::Success, PLAIN), "succeeded");
    assert_eq!(
        paint("error:", Tone::Error, COLOUR),
        "\x1b[31merror:\x1b[0m"
    );
}

#[test]
fn the_words_of_a_command_line_say_who_reads_a_refusal_of_them() {
    let asked = |line: &str| {
        let words: Vec<String> = line.split(' ').map(str::to_owned).collect();
        chooses(asked_by(&words), true)
    };
    assert_eq!(asked("clyote pipeline run orders"), View::Steps);
    assert_eq!(asked("clyote run orders --json"), View::Program);
    assert_eq!(asked("clyote --log-format json run"), View::Program);
    assert_eq!(asked("clyote --log-format=human run"), View::Logs);
    assert_eq!(asked("clyote --log-level debug run"), View::Logs);
}

#[test]
fn a_name_in_single_quotes_is_in_backticks_for_a_person() {
    assert_eq!(
        ticked("stream 'items' is not declared; name one of: 'a', 'ns/b'."),
        "stream `items` is not declared; name one of: `a`, `ns/b`."
    );
    for kept in [
        "the API's pages can't be read",
        "run clyote create pipeline orders --source-value name='a b'",
        "a lone ' stays",
    ] {
        assert_eq!(ticked(kept), kept);
    }
}

fn failures(items: &[(&str, &str)]) -> String {
    let items: Vec<(&str, String)> = items
        .iter()
        .map(|(code, block)| (*code, (*block).to_owned()))
        .collect();
    super::failure_text(&items, "✗ error:", PLAIN)
}

#[test]
fn a_source_status_reads_as_cause_details_what_to_do_and_code() {
    let text = failures(&[(
        "CLY-SOURCE-HTTP",
        "CLY-SOURCE-HTTP: Source HTTP resource was not found. status=404 category=system_error action=FAIL attempts=1 retry_exhausted=false\n",
    )]);
    let action = super::http_action(404).unwrap();
    assert!(
        text.starts_with(&format!(
            "✗ error: Source HTTP resource was not found.\n  status=404 category=system_error action=FAIL attempts=1 retry_exhausted=false\n  What to do: {action}\n  Code: CLY-SOURCE-HTTP\n"
        )),
        "{text}"
    );
    // `explain` would say the same a third time.
    assert!(!text.contains("explain CLY-SOURCE-HTTP"), "{text}");
}

#[test]
fn a_commands_own_line_gives_way_to_the_message_under_it() {
    let text = failures(&[(
        "pipeline_not_found",
        "Export failed: pipeline_not_found\nnothing is committed yet for pipeline nf.\n",
    )]);
    assert!(
        text.starts_with("✗ error: nothing is committed yet for pipeline nf.\n"),
        "{text}"
    );
    assert!(text.contains("  Code: pipeline_not_found\n"), "{text}");
    assert!(!text.contains("Export failed"), "{text}");
}

#[test]
fn a_diagnostic_says_its_file_and_key_and_a_line_without_a_code_stays_with_it() {
    let text = failures(&[
        (
            "CLY-MANIFEST-INVALID",
            "CLY-MANIFEST-INVALID [source] Remove this unknown field. at /network\n",
        ),
        ("The", "The second line.\n"),
    ]);
    assert!(
        text.starts_with(
            "✗ error: Remove this unknown field.\n  In the source file, at /network.\n  The second line.\n"
        ),
        "{text}"
    );
    assert_eq!(text.matches("✗ error:").count(), 1, "{text}");
}

/// With the default limits, a source that keeps answering 500 ends at the wait budget: more retries
/// would not help it.
#[test]
fn a_status_that_outlasts_the_retries_keeps_its_action() {
    for status in [500, 429] {
        let text = failures(&[(
            "CLY-EXECUTION-WAIT-EXCEEDS-BUDGET",
            &format!(
                "CLY-EXECUTION-WAIT-EXCEEDS-BUDGET: Source retry wait does not fit the remaining budget or time. status={status} category=transient_error action=RETRY attempts=5 retry_exhausted=false\n"
            ),
        )]);
        let action = super::http_action(status).unwrap();
        assert!(text.contains(&format!("What to do: {action}")), "{text}");
    }
}

#[test]
fn a_host_that_did_not_answer_is_the_cause_whatever_limit_stopped_the_run() {
    let text = failures(&[(
        "CLY-EXECUTION-WAIT-EXCEEDS-BUDGET",
        "CLY-EXECUTION-WAIT-EXCEEDS-BUDGET: Source transport failed. status=none attempts=1\nNothing answers at api.example.com: the name was not found.\n",
    )]);
    assert!(
        text.starts_with("✗ error: Nothing answers at api.example.com: the name was not found.\n"),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "What to do: {}",
            clyote_core::execution::UNANSWERED_ACTION
        )),
        "{text}"
    );
}

#[test]
fn a_query_typed_on_the_command_line_names_no_query_file() {
    let diagnostic = clyote_core::Diagnostic {
        code: "CLY-QUERY-TABLE-UNKNOWN",
        document: "query",
        path: String::new(),
        message: "No table is named `x`.",
        http_error: None,
    };
    let said = super::diagnostics_text(std::slice::from_ref(&diagnostic));
    assert!(said.contains("In the query file."), "{said}");
    super::query_is_inline();
    let said = super::diagnostics_text(std::slice::from_ref(&diagnostic));
    assert!(!said.contains("query file"), "{said}");
}

#[test]
fn the_format_of_a_file_counts_only_where_the_command_line_says_nothing() {
    let asked = Asked {
        has_view: true,
        ..Asked::default()
    };
    let taken = with_format(asked, LogFormat::Json, false).unwrap();
    assert_eq!(chooses(taken, true), View::Program);
    // The view of a person who named no level is still steps.
    let auto = with_format(asked, LogFormat::Auto, false).unwrap();
    assert_eq!(chooses(auto, true), View::Steps);
    assert!(with_format(asked, LogFormat::Json, true).is_none());
    let program = Asked {
        json: true,
        ..asked
    };
    assert!(with_format(program, LogFormat::Human, false).is_none());
    let flag = Asked {
        format: LogFormat::Human,
        ..asked
    };
    assert!(with_format(flag, LogFormat::Json, false).is_none());
}

// No file is involved in what the command line or a secret lacks.
#[test]
fn a_refusal_of_the_command_or_of_a_secret_names_no_file() {
    let said = |code: &'static str| {
        super::diagnostics_text(&[clyote_core::Diagnostic {
            code,
            document: "pipeline",
            path: String::new(),
            message: "Name the pipeline.",
            http_error: None,
        }])
    };
    for code in [
        "CLY-CLI-PIPELINE-REQUIRED",
        "CLY-SECRET-BACKEND-UNAVAILABLE",
    ] {
        assert!(
            !said(code).contains("In the pipeline file."),
            "{}",
            said(code)
        );
    }
    assert!(said("CLY-FILE-READ").contains("In the pipeline file."));
}

#[test]
fn the_fields_of_a_request_read_as_words() {
    assert_eq!(
        super::in_words(
            "status=404 category=system_error action=FAIL attempts=1 retry_exhausted=false"
        )
        .as_deref(),
        Some("The source answered HTTP 404 (1 attempt).")
    );
    assert_eq!(
        super::in_words(
            "status=none category=transient_error action=RETRY attempts=5 retry_exhausted=true"
        )
        .as_deref(),
        Some("No answer from the source (5 attempts).")
    );
    assert_eq!(super::in_words("Nothing answers at api.example.com."), None);
}

#[test]
fn a_used_up_limit_is_the_cause_and_no_key_is_blamed() {
    let text = failures(&[(
        "CLY-EXECUTION-WAIT-EXCEEDS-BUDGET",
        "CLY-EXECUTION-WAIT-EXCEEDS-BUDGET: Source retry wait does not fit the remaining budget \
         or time.\nstatus=403 category=config_error action=RATE_LIMITED attempts=1 \
         retry_exhausted=false\nThe limit of requests is used up until 06:46 UTC. Run again \
         then, or sign in: `auth_mode: token`.",
    )]);
    assert!(
        text.starts_with("✗ error: The limit of requests is used up until 06:46 UTC.\n"),
        "{text}"
    );
    assert!(
        text.contains("  What to do: Run again then, or sign in: `auth_mode: token`.\n"),
        "{text}"
    );
    assert!(!text.contains("Check the secrets"), "{text}");
}
