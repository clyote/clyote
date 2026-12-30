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
    assert_eq!(least_time([60], None, 60), None);
    assert_eq!(
        least_time([826], None, 60).as_deref(),
        Some("The calls take at least 12 min: 60 calls a minute (rate.requests_per_minute).")
    );
    // Each table has a rate of its own.
    assert_eq!(
        least_time([90, 90], None, 60).as_deref(),
        Some("The calls take at least 60 s: 60 calls a minute (rate.requests_per_minute).")
    );
    // A run makes no more calls than `limits.max_calls_per_run`, which its tables share.
    assert_eq!(least_time([826], Some(60), 60), None);
    assert_eq!(
        least_time([90, 90], Some(150), 60).as_deref(),
        Some("The calls take at least 30 s: 60 calls a minute (rate.requests_per_minute).")
    );
}

#[test]
fn calls_within_the_time_limit_are_no_overrun() {
    // 660 calls at 60 a minute take 600 s: at the limit, not over it.
    assert_eq!(Overrun::of([660], None, 60, 600), None);
    assert_eq!(Overrun::of([0], None, 60, 600), None);
    assert_eq!(Overrun::of([1351], Some(100), 60, 600), None);
    assert!(Overrun::of([661], None, 60, 600).is_some());
}

#[test]
fn an_overrun_names_a_time_limit_that_covers_the_calls_with_room() {
    let overrun = Overrun::of([1351], None, 60, 600).expect("over the limit");
    assert_eq!(
        overrun.least_time(),
        "The calls take at least 21 min: 60 calls a minute (rate.requests_per_minute)."
    );
    assert_eq!(
        overrun.said("sort"),
        "That is over the stage's time limit of 600 s (enrich.sort.limits.deadline_seconds): the run stops at the limit and commits nothing. The answers received are kept, so running again goes on. To finish in one run, set enrich.sort.limits.deadline_seconds to 1800."
    );
    let told = overrun.json("sort");
    assert_eq!(told["least_seconds"], 1291);
    assert_eq!(told["deadline_seconds"], 600);
    assert_eq!(told["suggested_deadline_seconds"], 1800);
    assert_eq!(
        told["message"],
        format!("{} {}", overrun.least_time(), overrun.said("sort"))
    );
    // Room is cut off where the setting ends: 80,000 s and a quarter more is past it.
    let near = Overrun::of([80_060], None, 60, 600).expect("over the limit");
    assert_eq!(near.json("sort")["suggested_deadline_seconds"], 86_400);
}

#[test]
fn an_overrun_past_the_most_the_setting_takes_says_to_raise_the_rate_or_run_again() {
    let overrun = Overrun::of([86_460], None, 60, 86_400);
    assert_eq!(overrun, None, "86,400 s is within the most");
    for calls in [86_461, 1_000_000] {
        let overrun = Overrun::of([calls], None, 60, 86_400).expect("over the most");
        assert_eq!(
            overrun.json("sort")["suggested_deadline_seconds"],
            Value::Null
        );
        let said = overrun.said("sort");
        assert!(
            said.ends_with(
                "The setting takes at most 86400: raise rate.requests_per_minute, or run again until it ends."
            ),
            "{said}"
        );
        assert!(!said.contains("To finish in one run"), "{said}");
    }
}
