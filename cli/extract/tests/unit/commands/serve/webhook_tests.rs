use super::*;

/// The failures in a row after `ends` children that each ended as `clean` says after `lived`.
fn failures_after(ends: u32, clean: bool, lived: Duration) -> u32 {
    (0..ends).fold(0, |failures, _| after_child(failures, clean, lived).0)
}

#[test]
fn only_a_run_that_failed_soon_after_its_start_counts_toward_stopping_the_service() {
    let short = Duration::from_secs(5);
    assert_eq!(failures_after(MAX_FAILURES_IN_A_ROW, true, short), 0);
    assert_eq!(
        failures_after(MAX_FAILURES_IN_A_ROW, false, short),
        MAX_FAILURES_IN_A_ROW
    );
    assert_eq!(failures_after(MAX_FAILURES_IN_A_ROW, false, HEALTHY), 0);
    // A run that ended well ends a row of failures.
    assert_eq!(after_child(9, true, short).0, 0);
}

#[test]
fn the_wait_grows_with_failures_and_a_very_short_session_is_not_restarted_at_once() {
    let at_once = Duration::from_millis(10);
    assert_eq!(after_child(0, true, at_once), (0, SHORTEST_SESSION));
    assert_eq!(
        after_child(0, true, Duration::from_secs(5)),
        (0, Duration::from_millis(100))
    );
    assert_eq!(after_child(0, false, at_once), (1, Duration::from_secs(2)));
    assert_eq!(after_child(8, false, at_once), (9, LONGEST_WAIT));
}
