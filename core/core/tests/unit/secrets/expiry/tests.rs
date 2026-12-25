use serde_json::json;

use super::*;

fn day(text: &str) -> NaiveDate {
    date(text).unwrap()
}

#[test]
fn a_block_is_read_as_its_reference_wherever_a_secret_is() {
    let mut pipeline = json!({
        "source": {"secrets": {"api_key": {"from": "env:ORDERS_KEY", "expires_on": "2031-03-10"}}},
        "destination": {"secrets": {"password": "env:ORDERS_PASSWORD"}},
        "enrich": {"labels": {"destination": {"secrets": {
            "token": {"from": "env:LABELS_TOKEN", "expires_on": "2031-04-01"}
        }}}},
    });
    let found = lift(&mut pipeline, true).unwrap();
    assert_eq!(pipeline["source"]["secrets"]["api_key"], "env:ORDERS_KEY");
    assert_eq!(
        pipeline["destination"]["secrets"]["password"],
        "env:ORDERS_PASSWORD"
    );
    assert_eq!(
        pipeline["enrich"]["labels"]["destination"]["secrets"]["token"],
        "env:LABELS_TOKEN"
    );
    let owners: Vec<&str> = found.iter().map(|secret| secret.owner.as_str()).collect();
    assert_eq!(owners, ["source", "enrich.labels"]);
    assert!(pipeline.get("transform").is_none());
}

#[test]
fn a_block_that_is_not_both_keys_and_a_date_is_refused_at_its_key() {
    for block in [
        json!({"from": "env:ORDERS_KEY"}),
        json!({"expires_on": "2031-03-10"}),
        json!({"from": "env:ORDERS_KEY", "expires_on": "10/03/2031"}),
        json!({"from": "env:ORDERS_KEY", "expires_on": "2031-3-10"}),
        json!({"from": "env:ORDERS_KEY", "expires_on": "2031-02-30"}),
        json!({"from": "env:ORDERS_KEY", "expires_on": "2031-03-10", "note": "x"}),
    ] {
        let mut pipeline = json!({"source": {"secrets": {"api_key": block}}});
        let refusal = lift(&mut pipeline, true).unwrap_err();
        assert_eq!(refusal.code, "CLY-SECRET-REFERENCE-INVALID", "{refusal:?}");
        assert_eq!(refusal.path, "/extract/source/secrets/api_key");
        assert!(refusal.message.len() <= 160);
    }
}

#[test]
fn the_notice_starts_fourteen_days_before_and_goes_on_after() {
    let secret = Expiring {
        owner: "source".to_owned(),
        name: "api_key".to_owned(),
        reference: "env:ORDERS_KEY".to_owned(),
        expires_on: day("2031-03-15"),
    };
    let said = |today: &str| secret.notice(day(today), NOTICE_DAYS);
    assert_eq!(said("2031-02-28"), None);
    assert_eq!(said("2031-03-01").unwrap(), "api_key expires in 14 days");
    assert_eq!(said("2031-03-06").unwrap(), "api_key expires in 9 days");
    assert_eq!(said("2031-03-14").unwrap(), "api_key expires in 1 day");
    assert_eq!(said("2031-03-15").unwrap(), "api_key expires today");
    assert_eq!(said("2031-03-16").unwrap(), "api_key expired 1 day ago");
    assert_eq!(said("2031-04-15").unwrap(), "api_key expired 31 days ago");
    // The number of days a `settings.yaml` gives: zero starts on the date itself.
    assert_eq!(secret.notice(day("2031-03-14"), 0), None);
    assert_eq!(
        secret.notice(day("2031-03-15"), 0).unwrap(),
        "api_key expires today"
    );
    assert_eq!(
        secret.notice(day("2031-02-13"), 30).unwrap(),
        "api_key expires in 30 days"
    );
    assert_eq!(secret.notice(day("2031-02-12"), 30), None);
    let destination = Expiring {
        owner: "destination".to_owned(),
        ..secret
    };
    assert_eq!(
        destination.notice(day("2031-03-06"), NOTICE_DAYS).unwrap(),
        "destination api_key expires in 9 days"
    );
}
