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

/// The default rate and time limit, with no cap and no count of tokens.
fn pace() -> Pace {
    Pace {
        requests_per_minute: 60,
        max_calls_per_run: None,
        requests_per_call: 1,
        deadline_seconds: 600,
        tables: 1,
    }
}

#[test]
fn a_plan_says_the_least_time_the_calls_take_at_the_rate() {
    assert_eq!(pace().least_time(&[60]), None);
    assert_eq!(
        pace().least_time(&[826]).as_deref(),
        Some("The calls may take at least 12 min: 60 calls a minute (rate.requests_per_minute).")
    );
    // Each table has a rate of its own.
    assert_eq!(
        pace().least_time(&[90, 90]).as_deref(),
        Some("The calls may take at least 60 s: 60 calls a minute (rate.requests_per_minute).")
    );
    // A run makes no more calls than `limits.max_calls_per_run`, which its tables share.
    let capped = |cap| Pace {
        max_calls_per_run: Some(cap),
        ..pace()
    };
    assert_eq!(capped(60).least_time(&[826]), None);
    assert_eq!(
        capped(150).least_time(&[90, 90]).as_deref(),
        Some("The calls may take at least 30 s: 60 calls a minute (rate.requests_per_minute).")
    );
    // A call whose tokens are counted first is two requests.
    let counted = Pace {
        requests_per_call: 2,
        ..pace()
    };
    assert_eq!(
        counted.least_time(&[90]).as_deref(),
        Some(
            "The calls may take at least 2 min: 60 requests a minute (rate.requests_per_minute), two for each call, as budget.max_input_tokens_per_item counts its tokens first."
        )
    );
}

#[test]
fn the_time_a_run_holds_back_counts_against_the_time_limit() {
    // Ten seconds to commit, and twenty for each table it writes.
    assert_eq!(time_held_back(1), Duration::from_secs(30));
    assert_eq!(time_held_back(2), Duration::from_secs(50));
    // 630 calls take 570 s: with 30 s held back, at the limit and not over it.
    assert!(Overrun::of(pace(), &[630]).is_none());
    assert!(Overrun::of(pace(), &[631]).is_some());
    // Each table still to write holds its own time back.
    let two = Pace {
        tables: 2,
        ..pace()
    };
    assert!(Overrun::of(two, &[610, 0]).is_none());
    assert!(Overrun::of(two, &[611, 0]).is_some());
    // A rate that holds no call is not what stops a run.
    assert!(Overrun::of(pace(), &[0]).is_none());
    assert!(
        Overrun::of(
            Pace {
                max_calls_per_run: Some(100),
                ..pace()
            },
            &[1351]
        )
        .is_none()
    );
    // 661 calls at 61 a minute take 590.2 s: over 590 by a part of a second.
    let odd = |deadline_seconds| Pace {
        requests_per_minute: 61,
        deadline_seconds,
        ..pace()
    };
    assert!(Overrun::of(odd(620), &[661]).is_some());
    assert!(Overrun::of(odd(621), &[661]).is_none());
}

#[test]
fn an_overrun_names_a_time_limit_with_room_for_the_calls() {
    let overrun = Overrun::of(pace(), &[1351]).expect("over the limit");
    assert_eq!(
        overrun.least_time(),
        "The calls may take at least 21 min: 60 calls a minute (rate.requests_per_minute)."
    );
    assert_eq!(
        overrun.said("sort"),
        "With the 30 s a run holds back to end, that is over the stage's time limit of 600 s (enrich.sort.limits.deadline_seconds): the run may stop at the limit and commit nothing. The answers received are kept, so running again goes on. To give it room, set enrich.sort.limits.deadline_seconds to 1800."
    );
    let told = overrun.json("sort");
    assert_eq!(told["least_seconds"], 1291);
    assert_eq!(told["held_back_seconds"], 30);
    assert_eq!(told["deadline_seconds"], 600);
    assert_eq!(told["suggested_deadline_seconds"], 1800);
    assert_eq!(
        told["message"],
        format!("{} {}", overrun.least_time(), overrun.said("sort"))
    );
    // Room is cut off where the setting ends.
    let near = Overrun::of(pace(), &[80_060]).expect("over the limit");
    assert_eq!(near.json("sort")["suggested_deadline_seconds"], 86_400);
}

#[test]
fn an_overrun_past_a_call_cap_promises_no_more_than_the_calls_of_a_run() {
    let capped = Pace {
        max_calls_per_run: Some(1000),
        ..pace()
    };
    let said = Overrun::of(capped, &[1351])
        .expect("over the limit")
        .said("sort");
    assert!(
        said.ends_with(
            "To give a run room for the 1000 calls of limits.max_calls_per_run, set enrich.sort.limits.deadline_seconds to 1500."
        ),
        "{said}"
    );
}

#[test]
fn an_overrun_past_the_most_the_setting_takes_says_to_raise_the_rate_or_run_again() {
    let most = Pace {
        deadline_seconds: 86_400,
        ..pace()
    };
    assert!(
        Overrun::of(most, &[86_430]).is_none(),
        "86,400 s is within the most"
    );
    for calls in [86_431, 1_000_000] {
        let overrun = Overrun::of(most, &[calls]).expect("over the most");
        assert_eq!(
            overrun.json("sort")["suggested_deadline_seconds"],
            Value::Null
        );
        let said = overrun.said("sort");
        assert!(
            said.ends_with(
                "The setting takes at most 86400: raise rate.requests_per_minute, or run it more than once."
            ),
            "{said}"
        );
        assert!(!said.contains("To give"), "{said}");
    }
}

#[test]
fn a_limit_within_what_a_run_holds_back_covers_no_call() {
    let short = Pace {
        deadline_seconds: 30,
        ..pace()
    };
    assert!(Overrun::of(short, &[0]).is_none());
    let overrun = Overrun::of(short, &[1]).expect("no call fits");
    assert_eq!(
        overrun.said("sort"),
        "The stage's time limit is 30 s (enrich.sort.limits.deadline_seconds), and a run holds 30 s back to end, so it cannot commit: a run with rows to ask about is refused before the first call. Set enrich.sort.limits.deadline_seconds to at least 31; 300 gives the calls room."
    );
    assert_eq!(overrun.json("sort")["message"], overrun.said("sort"));
    let least = Pace {
        deadline_seconds: 31,
        ..pace()
    };
    assert!(Overrun::of(least, &[1]).is_none());
}
