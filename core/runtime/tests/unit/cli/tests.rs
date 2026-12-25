use super::*;

#[test]
fn a_command_only_a_child_runs_is_unknown_when_it_is_typed() {
    let line = |list: &[&str]| -> Vec<OsString> { list.iter().map(OsString::from).collect() };
    for typed in [
        &["clyote", "transform"][..],
        &["clyote", "transform", "run", "--help"],
        &["clyote", "--json", "enrich", "run", "orders"],
        &["clyote", "--log-level", "debug", "enrich", "cache", "prune"],
        &["clyote", "help", "enrich", "plan"],
        &["clyote", "ops", "export"],
    ] {
        assert!(refuse_child_command(&line(typed)).is_some(), "{typed:?}");
    }
    for typed in [
        &["clyote"][..],
        &["clyote", "enrich"],
        &["clyote", "enrich", "eval", "orders"],
        &["clyote", "enrich", "--help"],
        &["clyote", "ops", "history"],
        &["clyote", "export", "orders"],
        &["clyote", "run", "transform"],
    ] {
        assert!(refuse_child_command(&line(typed)).is_none(), "{typed:?}");
    }
}

#[test]
fn the_log_variables_of_each_executable_are_its_own() {
    use clyote_core::product::env;
    assert_eq!(RUNTIME_LOG.level, env::LOG_LEVEL);
    assert_eq!(RUNTIME_LOG.quiet, env::QUIET);
    assert_eq!(TRANSFORM_LOG.level, env::TRANSFORM_LOG_LEVEL);
    assert_eq!(TRANSFORM_LOG.quiet, env::TRANSFORM_QUIET);
    assert_eq!(ENRICH_LOG.level, env::ENRICH_LOG_LEVEL);
    assert_eq!(ENRICH_LOG.quiet, env::ENRICH_QUIET);
}

#[test]
fn an_unobserved_command_runs_as_it_is_and_an_observed_one_returns_its_exit_code() {
    let ran = std::cell::Cell::new(0);
    let code = run_observed(None, || {
        ran.set(ran.get() + 1);
        ExitCode::from(3)
    });
    assert_eq!(code, ExitCode::from(3));
    let code = run_observed(Some(&CommandTelemetry::Own), || {
        ran.set(ran.get() + 1);
        ExitCode::from(4)
    });
    assert_eq!(code, ExitCode::from(4));
    let code = run_observed(Some(&crate::telemetry::observed("tool.status")), || {
        ran.set(ran.get() + 1);
        ExitCode::SUCCESS
    });
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(ran.get(), 3);
}

/// A hint is followed as it is written, so none names a flag or a command that is gone.
#[test]
fn no_hint_of_the_registry_names_a_removed_flag_or_command() {
    let flags: Vec<&str> = crate::limits::REMOVED_LIMIT_FLAGS
        .iter()
        .chain(crate::resources::REMOVED_RESOURCE_FLAGS)
        .map(|(flag, _)| *flag)
        .collect();
    let part = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
    for entry in clyote_core::diagnostic_registry::registry() {
        for text in [&entry.summary, &entry.action] {
            for word in text.split(|c| !part(c)) {
                // `export` has a `--max-records` of its own.
                assert!(
                    !flags.contains(&word) || text.contains("clyote export"),
                    "{}: {word}",
                    entry.code
                );
            }
            // No Source or Destination document exists: a Pipeline holds both as blocks.
            let said = text.to_lowercase();
            assert!(
                !said.contains("destination document") && !said.contains("source document"),
                "{}: {text}",
                entry.code
            );
        }
    }
}

fn settings(block: &str) -> clyote_core::settings::Settings {
    let text = format!("api_version: clyote/v1\nkind: settings\n{block}");
    clyote_core::settings::Settings::parse(text.as_bytes(), Path::new("/work/settings.yaml"))
        .unwrap()
}

#[test]
fn the_log_of_the_file_is_taken_and_not_by_a_command_of_the_mcp_server() {
    let settings = settings("log:\n  level: warn\n  format: json\n");
    assert_eq!(
        log_of_file(&settings, false),
        (
            Some(log::LogLevel::Warn),
            Some(crate::view::LogFormat::Json)
        )
    );
    assert_eq!(log_of_file(&settings, true), (None, None));
}
