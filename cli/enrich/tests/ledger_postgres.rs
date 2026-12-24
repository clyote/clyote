//! The installation's token ledger in a disposable PostgreSQL: several invocations, each on a
//! connection of its own, share one total, and a reader lists and reads what they wrote.

use chrono::Utc;
use clyote_enrich::GlobalError;
use clyote_enrich_cli::ledger::{self, EntryView, GlobalConfig};

/// Against a disposable loopback PostgreSQL, the fixture the adapter's own tests use. The password
/// reference names `CLYOTE_TEST_PG_PASSWORD`, which the test process must carry.
#[test]
#[ignore = "needs a disposable loopback PostgreSQL: CLYOTE_TEST_POSTGRES_DISPOSABLE=1, CLYOTE_TEST_POSTGRES_PORT and CLYOTE_TEST_PG_PASSWORD"]
fn invocations_share_one_total_in_postgres() {
    assert_eq!(
        std::env::var("CLYOTE_TEST_POSTGRES_DISPOSABLE").as_deref(),
        Ok("1"),
        "set CLYOTE_TEST_POSTGRES_DISPOSABLE=1 for an owned disposable fixture"
    );
    let port: u16 = std::env::var("CLYOTE_TEST_POSTGRES_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .expect("CLYOTE_TEST_POSTGRES_PORT must be an explicit port");
    let schema = format!("enrich_ledger_{}", std::process::id());
    let config = GlobalConfig::from_env(|name| match name {
        "CLYOTE_TOKEN_LIMIT" => Some("100".to_owned()),
        "CLYOTE_TOKEN_LEDGER" => Some(format!("postgres://127.0.0.1:{port}/clyote_test")),
        "CLYOTE_TOKEN_LEDGER_USERNAME" => Some("clyote_test".to_owned()),
        "CLYOTE_TOKEN_LEDGER_SECRET" => Some("env:CLYOTE_TEST_PG_PASSWORD".to_owned()),
        "CLYOTE_TOKEN_LEDGER_SCHEMA" => Some(schema.clone()),
        "CLYOTE_TOKEN_LEDGER_SSL_MODE" => Some("disable".to_owned()),
        _ => None,
    })
    .expect("a usable environment")
    .expect("a limit is set");
    let now = Utc::now();
    let used = || ledger::usage(&config, now).expect("read the ledger").used;
    // A reader of a ledger nobody wrote finds nothing.
    assert_eq!(used(), 0);
    assert_eq!(ledger::entries(&config, now), Ok(Vec::new()));

    let first = ledger::open(&config, "first", now);
    let second = ledger::open(&config, "second", now);
    first.reserve(60).expect("the first reservation");
    let Err(GlobalError::Over(reached)) = second.reserve(60) else {
        panic!("the second must see the first's reservation");
    };
    assert_eq!(reached.used, 60);
    first.settle(60, 10).expect("settle");
    second.reserve(60).expect("room once the first settled");
    let entry = |name: &str, reserved, used| EntryView {
        entry: name.to_owned(),
        reserved,
        used,
    };
    assert_eq!(
        ledger::entries(&config, now),
        Ok(vec![entry("first", 0, 10), entry("second", 60, 0)])
    );

    // Eight invocations race for the 30 tokens left: never more than three get 10 each.
    let winners: u64 = std::thread::scope(|scope| {
        let racing: Vec<_> = (0..8)
            .map(|number| {
                let config = &config;
                scope.spawn(move || {
                    ledger::open(config, &format!("race-{number}"), now)
                        .reserve(10)
                        .is_ok()
                })
            })
            .collect();
        racing
            .into_iter()
            .map(|one| u64::from(one.join().expect("a racing invocation")))
            .sum()
    });
    assert!(winners <= 3, "{winners}");
    assert_eq!(used(), 70 + 10 * winners);
}
