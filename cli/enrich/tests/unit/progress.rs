use super::*;

fn checkpoint(held_by_requests: bool) -> Checkpoint {
    Checkpoint {
        items_done: 0,
        items_total: 826,
        provider_calls: 0,
        cost_usd: 0.0,
        held_by_requests,
        held_by_tokens: false,
    }
}

#[test]
fn a_run_says_how_far_it_is_every_few_seconds_and_what_holds_it() {
    let began = Instant::now();
    let at = |seconds| began + Duration::from_secs(seconds);
    let mut progress = Progress::new("characters", 826, 60, 1_000_000, began);

    assert_eq!(progress.line(1, 1, &checkpoint(false), at(1)), None);
    assert_eq!(
        progress.line(30, 30, &checkpoint(false), at(5)).as_deref(),
        Some("  characters: 30 of 826 rows, 30 model calls")
    );
    // The rate held a call since the last line, though not the one just answered.
    assert_eq!(progress.line(60, 60, &checkpoint(true), at(6)), None);
    assert_eq!(
        progress.line(64, 64, &checkpoint(false), at(10)).as_deref(),
        Some(
            "  characters: 64 of 826 rows, 64 model calls, held at 60 calls a minute (rate.requests_per_minute)"
        )
    );
    assert_eq!(progress.line(826, 826, &checkpoint(true), at(900)), None);
}

#[test]
fn a_plan_says_the_least_time_the_calls_take_at_the_rate() {
    assert_eq!(least_time([60], 60), None);
    assert_eq!(
        least_time([826], 60).as_deref(),
        Some("The calls take at least 12 min: 60 calls a minute (rate.requests_per_minute).")
    );
    // Each table has a rate of its own.
    assert_eq!(
        least_time([90, 90], 60).as_deref(),
        Some("The calls take at least 60 s: 60 calls a minute (rate.requests_per_minute).")
    );
}
