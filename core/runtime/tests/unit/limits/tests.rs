use super::*;

#[test]
fn pipeline_limits_override_run_and_probe_defaults() {
    let pipeline = PipelineLimits {
        deadline_seconds: Some(900),
        records: Some(5),
        ..PipelineLimits::default()
    };
    let run = run_limits(&pipeline);
    assert_eq!(run.elapsed, Duration::from_secs(900));
    assert_eq!(run.records, 5);
    assert_eq!(run.pages, Limits::run_default().pages);

    let probe = probe_limits(&pipeline);
    assert_eq!(probe.elapsed, Duration::from_secs(900));
    assert_eq!(probe.records, 5);
    assert_eq!(probe.pages, Limits::default().pages);

    let default_probe = probe_limits(&PipelineLimits::default());
    assert_eq!(default_probe.elapsed, Limits::default().elapsed);
    let default_run = run_limits(&PipelineLimits::default());
    assert_eq!(default_run.elapsed, Limits::run_default().elapsed);
}

#[test]
fn a_time_limit_is_too_short_at_what_a_run_holds_back_and_under() {
    assert_eq!(time_held_back(1), Duration::from_secs(30));
    assert_eq!(time_limit_too_short(31, 1), None);
    assert_eq!(
        time_limit_too_short(30, 1).as_deref(),
        Some(
            "30 s, and a run holds 30 s back to end (10 s, and 20 s for each output table it has to write, 1 here), so it cannot commit. Set it to at least 31; reading the rows and the calls need their time on top of that."
        )
    );
    assert!(time_limit_too_short(50, 2).is_some());
    assert_eq!(time_limit_too_short(51, 2), None);

    // Before a run, the words are about one that has every table to write.
    assert_eq!(time_limit_too_short_for_all(51, 2), None);
    assert_eq!(
        time_limit_too_short_for_all(50, 2).as_deref(),
        Some(
            "50 s, and a run with both output tables to write holds 50 s back to end (10 s, and 20 s for each table), so it cannot commit: with rows to ask about, it is refused before its first call. Set it to at least 51; reading the rows and the calls need their time on top of that."
        )
    );
    assert!(
        time_limit_too_short_for_all(30, 1)
            .unwrap()
            .contains("a run with its output table to write holds 30 s")
    );
    assert!(
        time_limit_too_short_for_all(70, 3)
            .unwrap()
            .contains("a run with all 3 output tables to write holds 70 s")
    );
}
