use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::TimeZone;
use clyote_core::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, VersionedObject,
};

use super::*;

type Objects = Arc<Mutex<BTreeMap<String, (Vec<u8>, u64)>>>;

/// A control store in memory with the generation rules of the real ones: a swap with a generation
/// that is not the current one is a conflict, and one writer wins. Clones share the objects.
#[derive(Clone, Default)]
struct Shared {
    objects: Objects,
    down: Arc<AtomicBool>,
    /// The number of next writes that the store takes and whose answers are lost.
    lost: Arc<AtomicUsize>,
    /// The next write is sent twice by the client, which hears only of the second: a conflict.
    twice: Arc<AtomicBool>,
}

impl Shared {
    fn guard(&self) -> Result<(), CommitError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(CommitError::StoreFailure);
        }
        Ok(())
    }
}

impl CommitControlPort for Shared {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        self.guard()?;
        Ok(self
            .objects
            .lock()
            .unwrap()
            .get(path)
            .map(|(bytes, generation)| VersionedObject {
                bytes: bytes.clone(),
                generation: *generation,
            }))
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        self.guard()?;
        let mut objects = self.objects.lock().unwrap();
        if objects.contains_key(path) {
            return Err(CommitError::ConcurrentModification);
        }
        objects.insert(path.to_owned(), (bytes, 1));
        Ok(1)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        self.guard()?;
        let mut objects = self.objects.lock().unwrap();
        let current = objects.get(path).map(|(_, generation)| *generation);
        if current != expected {
            return Ok(CasResult::Conflict);
        }
        let generation = current.unwrap_or(0) + 1;
        objects.insert(path.to_owned(), (bytes, generation));
        if self.twice.swap(false, Ordering::SeqCst) {
            return Ok(CasResult::Conflict);
        }
        if self
            .lost
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err(CommitError::OutcomeUnknown);
        }
        Ok(CasResult::Written { generation })
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        _: usize,
        _: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.guard()?;
        Ok(self
            .objects
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, _)| name.starts_with(prefix))
            .map(|(name, (bytes, generation))| ListedObject {
                path: name.clone(),
                generation: *generation,
                updated_at: chrono::DateTime::UNIX_EPOCH,
                bytes: bytes.len() as u64,
            })
            .collect())
    }
}

fn config(limit: u64, period: Option<Period>) -> GlobalConfig {
    GlobalConfig {
        limit,
        period,
        location: Location::Directory(PathBuf::from("/ledger")),
    }
}

fn at(day: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, day, 10, 0, 0).unwrap()
}

fn invocation(shared: &Shared, config: &GlobalConfig, id: &str, day: u32) -> Ledger<Shared> {
    let store = Arc::new(ResultStore::new(shared.clone(), ""));
    Ledger::new(store, config, id, at(day))
}

fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let pairs: BTreeMap<String, String> = pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect();
    move |name| pairs.get(name).cloned()
}

fn over(error: GlobalError) -> LimitReached {
    match error {
        GlobalError::Over(reached) => reached,
        GlobalError::Unreachable(message) => panic!("unreachable: {message}"),
    }
}

#[test]
fn the_environment_names_the_total_the_period_and_the_ledger() {
    assert_eq!(GlobalConfig::from_env(env(&[])), Ok(None));
    let found = GlobalConfig::from_env(env(&[
        (ENV_LIMIT, "5000000"),
        (ENV_PERIOD, "month"),
        (ENV_LEDGER, "gs://shared-bucket/ledgers/"),
    ]))
    .unwrap()
    .unwrap();
    assert_eq!(found.limit, 5_000_000);
    assert_eq!(found.period, Some(Period::Month));
    assert_eq!(
        found.location,
        Location::Gcs {
            bucket: "shared-bucket".to_owned(),
            prefix: "ledgers".to_owned()
        }
    );
    let local = GlobalConfig::from_env(env(&[
        (ENV_LIMIT, "10"),
        (ENV_LEDGER, "/var/clyote-enrich"),
    ]))
    .unwrap()
    .unwrap();
    assert_eq!(local.period, None);
    assert_eq!(local.location.text(), "/var/clyote-enrich");
}

#[test]
fn a_limit_without_a_ledger_or_with_a_bad_value_does_not_start() {
    let refusal = |pairs: &[(&str, &str)]| GlobalConfig::from_env(env(pairs)).unwrap_err();
    assert_eq!(
        refusal(&[(ENV_LIMIT, "100")]).code,
        "ENR-TOKEN-LEDGER-REQUIRED"
    );
    for pairs in [
        vec![(ENV_LIMIT, "0"), (ENV_LEDGER, "/l")],
        vec![(ENV_LIMIT, "-5"), (ENV_LEDGER, "/l")],
        vec![(ENV_LIMIT, "many"), (ENV_LEDGER, "/l")],
        vec![(ENV_LIMIT, "5"), (ENV_PERIOD, "week"), (ENV_LEDGER, "/l")],
        vec![(ENV_LIMIT, "5"), (ENV_LEDGER, "relative/dir")],
        vec![(ENV_LIMIT, "5"), (ENV_LEDGER, "gs://")],
    ] {
        assert_eq!(
            refusal(&pairs).code,
            "ENR-TOKEN-LEDGER-INVALID",
            "{pairs:?}"
        );
    }
    // The refusal names the variable to change.
    assert!(
        refusal(&[(ENV_LIMIT, "0"), (ENV_LEDGER, "/l")])
            .message
            .contains(ENV_LIMIT)
    );
}

#[test]
fn a_second_invocation_sees_the_reservation_of_the_first() {
    let shared = Shared::default();
    let config = config(1000, None);
    let first = invocation(&shared, &config, "a", 5);
    let second = invocation(&shared, &config, "b", 5);

    first.reserve(600).unwrap();
    let reached = over(second.reserve(600).unwrap_err());
    assert_eq!(reached.level, Level::Global);
    assert_eq!(reached.key, ENV_LIMIT);
    assert_eq!(
        (reached.used, reached.limit, reached.needed),
        (600, 1000, 600)
    );
    assert_eq!(reached.remaining(), 400);
    assert_eq!(reached.ledger, "/ledger");
    // The refused call left nothing reserved.
    assert_eq!(second.used().unwrap(), 600);

    // The call cost less than it reserved: the difference is free again.
    first.settle(600, 300).unwrap();
    assert_eq!(second.used().unwrap(), 300);
    second.reserve(600).unwrap();
    second.settle(600, 600).unwrap();
    assert_eq!(first.used().unwrap(), 900);
    // The tokens a call used stay counted: the next call that does not fit is refused.
    let reached = over(first.reserve(200).unwrap_err());
    assert_eq!((reached.used, reached.needed), (900, 200));
}

#[test]
fn invocations_racing_for_the_last_tokens_never_pass_the_limit() {
    let shared = Shared::default();
    let config = config(1000, None);
    let admitted = Arc::new(AtomicBool::new(false));
    let successes = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..12)
            .map(|index| {
                let shared = shared.clone();
                let config = config.clone();
                let admitted = Arc::clone(&admitted);
                scope.spawn(move || {
                    let ledger = invocation(&shared, &config, &format!("racer-{index}"), 5);
                    let won = ledger.reserve(300).is_ok();
                    if won {
                        admitted.store(true, Ordering::SeqCst);
                    }
                    won
                })
            })
            .collect();
        handles
            .into_iter()
            .filter_map(|handle| handle.join().unwrap().then_some(()))
            .count()
    });
    // Every call reserved what it may cost, so nobody may take more than three of the four that
    // would not fit; racers that see one another may all be refused, but none gets past the limit.
    assert!(successes <= 3, "{successes} calls were admitted");
    let held = invocation(&shared, &config, "reader", 5).used().unwrap();
    assert!(held <= 1000, "{held} tokens are held");
    assert_eq!(held, 300 * successes as u64);
}

#[test]
fn a_ledger_that_cannot_be_reached_lets_no_call_through() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "a", 5);
    ledger.reserve(100).unwrap();
    shared.down.store(true, Ordering::SeqCst);
    assert!(matches!(
        ledger.reserve(100),
        Err(GlobalError::Unreachable(_))
    ));
    assert!(matches!(
        ledger.check(100),
        Err(GlobalError::Unreachable(_))
    ));
    assert!(ledger.settle(100, 100).is_err());
    assert!(ledger.record(100).is_err());
    // A ledger that is back is read again: the failed calls changed nothing.
    shared.down.store(false, Ordering::SeqCst);
    assert_eq!(ledger.used().unwrap(), 100);
}

#[test]
fn a_crash_leaves_its_reservation_counted_until_it_is_released() {
    let shared = Shared::default();
    let config = config(1000, None);
    let dead = invocation(&shared, &config, "dead", 5);
    dead.reserve(500).unwrap();
    dead.settle(0, 0).unwrap();
    let live = invocation(&shared, &config, "live", 5);
    // The crashed invocation never settled: its 500 still count.
    assert_eq!(over(live.reserve(600).unwrap_err()).used, 500);

    let store = ResultStore::new(shared.clone(), "");
    assert_eq!(reserved_in(&store, "dead").unwrap(), 500);
    assert_eq!(release_in(&store, "dead").unwrap(), 500);
    assert_eq!(release_in(&store, "dead").unwrap(), 0, "released once");
    assert_eq!(release_in(&store, "never-ran").unwrap(), 0);
    live.reserve(600).unwrap();

    // What the dead invocation really used stays.
    let paid = invocation(&shared, &config, "paid", 5);
    paid.reserve(100).unwrap();
    paid.settle(100, 80).unwrap();
    paid.reserve(50).unwrap();
    assert_eq!(release_in(&store, "paid").unwrap(), 50);
    assert_eq!(paid.used().unwrap(), 600 + 80);
}

#[test]
fn a_batch_job_is_checked_when_submitted_and_recorded_when_collected() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "batch", 5);
    ledger.check(1000).unwrap();
    assert_eq!(over(ledger.check(1001).unwrap_err()).needed, 1001);
    ledger.record(700).unwrap();
    assert_eq!(over(ledger.check(400).unwrap_err()).used, 700);
    ledger.check(300).unwrap();
}

#[test]
fn two_batch_jobs_cannot_together_pass_the_limit() {
    let shared = Shared::default();
    let config = config(100, None);
    let first = invocation(&shared, &config, "submit-a", 5);
    let second = invocation(&shared, &config, "submit-b", 5);
    let handle = first.reserve_job("job-one", 60).unwrap();
    // The second job sees the hold of the first: 60 held plus 60 asked is over 100.
    let reached = over(second.reserve_job("job-two", 60).unwrap_err());
    assert_eq!((reached.used, reached.needed), (60, 60));
    // A refused job holds nothing, so a smaller one fits beside the first.
    second.reserve_job("job-three", 40).unwrap();
    assert_eq!(first.used().unwrap(), 100);
    // Settling the first at what it cost releases the rest of its hold.
    first.settle_job("job-one", &handle, 25).unwrap();
    assert_eq!(first.used().unwrap(), 25 + 40);
}

#[test]
fn a_hold_is_settled_by_any_invocation_and_settling_twice_counts_once() {
    let shared = Shared::default();
    let config = config(1000, None);
    let submitter = invocation(&shared, &config, "submit", 5);
    let handle = submitter.reserve_job("job-one", 400).unwrap();
    // Another invocation settles it through the handle it was given.
    let collector = invocation(&shared, &config, "collect", 5);
    collector.settle_job("job-one", &handle, 300).unwrap();
    collector.settle_job("job-one", &handle, 300).unwrap();
    assert_eq!(collector.used().unwrap(), 300);
    // A job that failed gives its hold back.
    let failed = submitter.reserve_job("job-two", 200).unwrap();
    submitter.settle_job("job-two", &failed, 0).unwrap();
    assert_eq!(submitter.used().unwrap(), 300);
}

#[test]
fn a_hold_made_twice_for_one_job_counts_once() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "submit", 5);
    ledger.reserve_job("job-one", 400).unwrap();
    ledger.reserve_job("job-one", 400).unwrap();
    assert_eq!(ledger.used().unwrap(), 400);
}

#[test]
fn a_job_without_a_hold_is_recorded_on_the_invocation_that_settles_it() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "collect", 5);
    ledger.settle_job("job-old", "", 120).unwrap();
    assert_eq!(ledger.used().unwrap(), 120);
}

#[test]
fn the_entries_tell_a_batch_hold_from_an_invocation() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "run-1", 5);
    ledger.reserve(30).unwrap();
    ledger.reserve_job("job-one", 70).unwrap();
    let store = Arc::new(ResultStore::new(shared.clone(), ""));
    let listed = entries_in(&store, &period_key(config.period, at(5))).unwrap();
    let names: Vec<(&str, bool, u64)> = listed
        .iter()
        .map(|view| (view.entry.as_str(), view.is_job(), view.reserved))
        .collect();
    assert_eq!(names, [("job-job-one", true, 70), ("run-1", false, 30)]);
}

#[test]
fn a_new_period_starts_from_zero() {
    for (period, same, next) in [(Some(Period::Day), 5, 6), (Some(Period::Month), 5, 31)] {
        let shared = Shared::default();
        let config = config(1000, period);
        let first = invocation(&shared, &config, "a", same);
        first.reserve(900).unwrap();
        first.settle(900, 900).unwrap();
        let again = invocation(&shared, &config, "b", same);
        assert!(again.reserve(200).is_err(), "{period:?} same period");
        if period == Some(Period::Month) {
            // 31 December is still December: the month restarts only in January.
            assert!(
                invocation(&shared, &config, "c", next)
                    .reserve(200)
                    .is_err()
            );
            continue;
        }
        invocation(&shared, &config, "c", next)
            .reserve(200)
            .unwrap();
    }
    let january = Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap();
    assert_eq!(period_key(Some(Period::Month), january), "mo=2027-01");
    assert_eq!(period_key(Some(Period::Day), january), "dt=2027-01-01");
    assert_eq!(period_key(None, january), "total");
}

#[test]
fn a_record_that_is_not_a_ledger_record_is_a_ledger_that_cannot_be_read() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "a", 5);
    ledger.reserve(1).unwrap();
    let name = shared
        .objects
        .lock()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    shared
        .objects
        .lock()
        .unwrap()
        .insert(name, (b"{".to_vec(), 9));
    assert!(matches!(
        invocation(&shared, &config, "b", 5).reserve(1),
        Err(GlobalError::Unreachable(_))
    ));
}

#[test]
fn a_reservation_whose_answer_is_lost_counts_as_spent() {
    let shared = Shared::default();
    let config = config(100, None);
    let first = invocation(&shared, &config, "first", 5);
    let second = invocation(&shared, &config, "second", 5);
    shared.lost.store(1, Ordering::SeqCst);
    assert!(matches!(
        first.reserve(60),
        Err(GlobalError::Unreachable(_))
    ));
    // The store took it: the other invocation counts it.
    assert_eq!(over(second.reserve(60).unwrap_err()).used, 60);
    // The first goes on counting it, over the record its lost write left.
    first.reserve(10).unwrap();
    assert_eq!(second.used().unwrap(), 70);
}

#[test]
fn what_a_failed_write_held_is_carried_by_the_next_one() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "run", 5);
    ledger.reserve(50).unwrap();
    shared.down.store(true, Ordering::SeqCst);
    assert!(ledger.settle(50, 40).is_err());
    shared.down.store(false, Ordering::SeqCst);
    // 40 spent by the first call and 10 reserved for the second.
    ledger.reserve(10).unwrap();
    assert_eq!(ledger.used().unwrap(), 50);
    ledger.settle(10, 5).unwrap();
    assert_eq!(ledger.used().unwrap(), 45);
}

#[test]
fn a_job_hold_the_client_sent_twice_is_still_checked_against_the_limit() {
    let shared = Shared::default();
    let config = config(100, None);
    let first = invocation(&shared, &config, "first", 5);
    let second = invocation(&shared, &config, "second", 5);
    first.reserve_job("job-one", 60).unwrap();
    shared.twice.store(true, Ordering::SeqCst);
    let reached = over(second.reserve_job("job-two", 60).unwrap_err());
    assert_eq!((reached.used, reached.needed), (60, 60));
    assert_eq!(first.used().unwrap(), 60);

    // A hold whose answer is lost refuses the job and stays counted.
    shared.lost.store(1, Ordering::SeqCst);
    assert!(matches!(
        second.reserve_job("job-three", 30),
        Err(GlobalError::Unreachable(_))
    ));
    assert_eq!(first.used().unwrap(), 90);
}

#[cfg(any(feature = "s3", feature = "azure", feature = "postgres-destination"))]
/// The environment of a ledger at `address`, with `more`.
fn ledger_at<'a>(address: &'a str, more: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut pairs = vec![(ENV_LIMIT, "10"), (ENV_LEDGER, address)];
    pairs.extend_from_slice(more);
    pairs
}

#[cfg(any(feature = "s3", feature = "azure", feature = "postgres-destination"))]
fn location(pairs: &[(&str, &str)]) -> Result<Location, Refusal> {
    GlobalConfig::from_env(env(pairs)).map(|found| found.expect("a limit is set").location)
}

#[cfg(feature = "s3")]
#[test]
fn an_s3_ledger_takes_what_the_aws_variables_give() {
    let found = location(&ledger_at(
        "s3://budgets/team/",
        &[("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:4566")],
    ))
    .unwrap();
    assert_eq!(found.text(), "s3://budgets/team");
    let Location::S3 {
        bucket,
        prefix,
        document,
    } = found
    else {
        panic!("an s3 location");
    };
    assert_eq!((bucket.as_str(), prefix.as_str()), ("budgets", "team"));
    assert_eq!(document["endpoint"], "http://127.0.0.1:4566");
    // No signature or token is written in an address, and the address is not echoed.
    for address in [
        "s3://budgets?sig=s3cr3t",
        "s3://key:s3cr3t@budgets",
        "s3://",
    ] {
        let refusal = location(&ledger_at(address, &[])).unwrap_err();
        assert_eq!(refusal.code, "ENR-TOKEN-LEDGER-INVALID", "{address}");
        assert!(!refusal.message.contains("s3cr3t"), "{}", refusal.message);
    }
}

#[cfg(feature = "azure")]
#[test]
fn an_az_ledger_needs_the_account_and_names_its_key_by_reference() {
    let refusal = location(&ledger_at("az://budgets", &[])).unwrap_err();
    assert_eq!(refusal.code, "ENR-TOKEN-LEDGER-INVALID");
    assert!(
        refusal.message.contains("AZURE_STORAGE_ACCOUNT"),
        "{}",
        refusal.message
    );
    let found = location(&ledger_at(
        "az://budgets/team",
        &[
            ("AZURE_STORAGE_ACCOUNT", "devacct"),
            ("AZURE_STORAGE_KEY", "a2V5"),
        ],
    ))
    .unwrap();
    assert_eq!(found.text(), "az://budgets/team");
    let Location::AzureBlob { document, .. } = found else {
        panic!("an azure location");
    };
    assert_eq!(document["secret"], "env:AZURE_STORAGE_KEY");
    assert!(!document.to_string().contains("a2V5"), "{document}");
}

#[cfg(feature = "postgres-destination")]
#[test]
fn a_postgres_ledger_is_opened_like_a_control_block() {
    let user = [
        (ENV_USERNAME, "ledger"),
        (ENV_SECRET, "env:LEDGER_PASSWORD"),
    ];
    let found = location(&ledger_at("postgres://db.example.test:6432/state", &user)).unwrap();
    assert_eq!(found.text(), "postgres://db.example.test:6432/state");
    let Location::Postgres { control, .. } = found else {
        panic!("a postgres location");
    };
    assert_eq!(
        control.place(),
        serde_json::json!({
            "type": "postgres",
            "database": "state",
            "host": "db.example.test",
            "port": 6432,
            "schema": "clyote",
        })
    );
    assert_eq!(control.secret_reference(), Some("env:LEDGER_PASSWORD"));
    let mut local = user.to_vec();
    local.push((ENV_SSL_MODE, "disable"));
    local.push((ENV_SCHEMA, "budgets"));
    assert!(location(&ledger_at("postgres://127.0.0.1/state", &local)).is_ok());
    assert!(location(&ledger_at("postgres://[::1]:5433/state", &local)).is_ok());
    // TLS is turned off for a server on this machine only.
    let refusal = location(&ledger_at("postgres://db.example.test/state", &local)).unwrap_err();
    assert!(
        refusal.message.contains(ENV_SSL_MODE),
        "{}",
        refusal.message
    );
}

#[cfg(feature = "postgres-destination")]
#[test]
fn a_postgres_ledger_never_takes_a_password_where_it_would_be_read() {
    let user = [
        (ENV_USERNAME, "ledger"),
        (ENV_SECRET, "env:LEDGER_PASSWORD"),
    ];
    for address in [
        "postgres://ledger:s3cr3t@db.example.test/state",
        "postgres://db.example.test/state?password=s3cr3t",
        "postgres://db.example.test",
        "postgres://db.example.test/state/more",
        "postgres://db.example.test:port/state",
        "postgres://::1/state",
    ] {
        let refusal = location(&ledger_at(address, &user)).unwrap_err();
        assert_eq!(refusal.code, "ENR-TOKEN-LEDGER-INVALID", "{address}");
        assert!(!refusal.message.contains("s3cr3t"), "{}", refusal.message);
    }
    let address = "postgres://db.example.test/state";
    // The password itself in the place of its reference.
    let refusal = location(&ledger_at(
        address,
        &[(ENV_USERNAME, "ledger"), (ENV_SECRET, "s3cr3t")],
    ))
    .unwrap_err();
    assert!(refusal.message.contains(ENV_SECRET), "{}", refusal.message);
    assert!(!refusal.message.contains("s3cr3t"), "{}", refusal.message);
    for (missing, given) in [
        (ENV_USERNAME, (ENV_SECRET, "env:LEDGER_PASSWORD")),
        (ENV_SECRET, (ENV_USERNAME, "ledger")),
    ] {
        let refusal = location(&ledger_at(address, &[given])).unwrap_err();
        assert!(refusal.message.contains(missing), "{}", refusal.message);
    }
}

#[test]
fn the_token_limit_of_settings_yaml_stands_where_no_variable_is_set() {
    let settings = clyote_core::settings::Settings::parse(
        b"api_version: clyote/v1\nkind: settings\nenrich:\n  token_limit: 100\n  token_limit_period: day\n",
        std::path::Path::new("/work/settings.yaml"),
    )
    .unwrap();
    let unset = |_: &str| None::<String>;
    assert_eq!(
        layered("CLYOTE_TOKEN_LIMIT", unset, Some(&settings)),
        Some("100".to_owned())
    );
    assert_eq!(
        layered("CLYOTE_TOKEN_LIMIT_PERIOD", unset, Some(&settings)),
        Some("day".to_owned())
    );
    assert_eq!(layered("CLYOTE_TOKEN_LEDGER", unset, Some(&settings)), None);
    // A variable that is set wins, also one that is not a number: it is refused.
    let set = |_: &str| Some("7".to_owned());
    assert_eq!(
        layered("CLYOTE_TOKEN_LIMIT", set, Some(&settings)),
        Some("7".to_owned())
    );
    assert_eq!(layered("CLYOTE_TOKEN_LIMIT", unset, None), None);
}

/// `enrich.token_ledger` of `settings.yaml` names the same ledgers `CLYOTE_TOKEN_LEDGER` does.
#[test]
fn a_ledger_of_settings_yaml_is_read_as_the_variable_is() {
    let others = [
        (ENV_USERNAME, "ledger"),
        (ENV_SECRET, "env:LEDGER_PASSWORD"),
        ("AZURE_STORAGE_ACCOUNT", "devacct"),
        ("AZURE_STORAGE_KEY", "a2V5"),
    ];
    let outcome = |found: Result<Option<GlobalConfig>, Refusal>| {
        found
            .map(|config| config.expect("a limit is set").location.text())
            .map_err(|refusal| (refusal.code, refusal.message))
    };
    for (address, opens_in_every_build) in [
        ("/var/lib/clyote/tokens", true),
        ("gs://budgets/team", true),
        ("s3://budgets/team", false),
        ("az://budgets/team", false),
        ("postgres://db.example.test:6432/state", false),
        (" /var/lib/clyote/tokens ", false),
        // Refused by the ledger, from the file as from the variable.
        ("ftp://budgets/team", false),
    ] {
        let text = format!(
            "api_version: clyote/v1\nkind: settings\nenrich:\n  token_limit: 10\n  token_ledger: \"{address}\"\n"
        );
        let settings = clyote_core::settings::Settings::parse(
            text.as_bytes(),
            std::path::Path::new("/work/settings.yaml"),
        )
        .unwrap();
        let from_file = outcome(GlobalConfig::from_env(|name| {
            layered(name, env(&others), Some(&settings))
        }));
        let mut variables = others.to_vec();
        variables.extend([(ENV_LIMIT, "10"), (ENV_LEDGER, address)]);
        assert_eq!(
            from_file,
            outcome(GlobalConfig::from_env(env(&variables))),
            "{address}"
        );
        if opens_in_every_build {
            assert_eq!(from_file.as_deref(), Ok(address), "{address}");
        }
        if let Err((_, message)) = &from_file {
            assert!(!message.contains("s3cr3t"), "{message}");
        }
    }
    // A credential in the address: the ledger refuses the variable, and `settings.yaml` is
    // refused already when it is read, so that no version of it is published with one.
    for address in [
        "s3://key:s3cr3t@budgets",
        "postgres://db.example.test/state?password=s3cr3t",
    ] {
        let text = format!(
            "api_version: clyote/v1\nkind: settings\nenrich:\n  token_limit: 10\n  token_ledger: \"{address}\"\n"
        );
        let refusal = clyote_core::settings::Settings::parse(
            text.as_bytes(),
            std::path::Path::new("/work/settings.yaml"),
        )
        .unwrap_err();
        assert!(!format!("{refusal:?}").contains("s3cr3t"), "{refusal:?}");
        let mut variables = others.to_vec();
        variables.extend([(ENV_LIMIT, "10"), (ENV_LEDGER, address)]);
        let (_, message) = outcome(GlobalConfig::from_env(env(&variables))).unwrap_err();
        assert!(!message.contains("s3cr3t"), "{message}");
    }
}

#[test]
fn a_release_reads_the_settings_a_run_reads() {
    let folder = std::env::temp_dir().join(format!("clyote-release-{}", std::process::id()));
    let project = folder.join("project");
    let manifests = folder.join("manifests-only");
    std::fs::create_dir_all(project.join("pipelines")).unwrap();
    std::fs::create_dir_all(manifests.join("manifests")).unwrap();
    let home = || PathBuf::from("/clyote-home/.clyote");
    let of = |location: Option<&str>, here: &Path| {
        settings_folder(location.map(PathBuf::from), here, home)
    };
    // The config location, even from inside a project.
    assert_eq!(of(Some("/published"), &project), Path::new("/published"));
    // Else the project one is in.
    assert_eq!(of(None, &project), project);
    assert_eq!(of(None, &manifests), manifests);
    // Else `config/` of the configuration folder, where the Pipelines kept there are.
    assert_eq!(of(None, &folder), Path::new("/clyote-home/.clyote/config"));
    std::fs::remove_dir_all(&folder).unwrap();
}

/// `--secret-ref` need not list the password of a ledger the environment names. A ledger that
/// `settings.yaml` names stays on the list.
#[test]
fn only_a_ledger_the_environment_names_reads_its_password_beside_the_list() {
    let reference = "projects/p/secrets/ledger/versions/latest";
    let named = [
        (ENV_LEDGER, "postgres://db.example.test/state"),
        (ENV_SECRET, reference),
    ];
    assert_eq!(
        of_the_operator(Some(reference), env(&named)),
        Some(reference)
    );
    // The ledger is from `settings.yaml`: only the password is in the environment.
    let from_settings = [(ENV_SECRET, reference)];
    assert_eq!(of_the_operator(Some(reference), env(&from_settings)), None);
    let another = "projects/p/secrets/other/versions/latest";
    assert_eq!(of_the_operator(Some(another), env(&named)), None);
    assert_eq!(of_the_operator(None, env(&named)), None);
}
