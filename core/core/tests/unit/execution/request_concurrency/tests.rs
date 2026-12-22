use super::*;
use crate::execution::compile::compile;
use crate::execution::tests::{documents, stream};
use serde_json::{Value, json};

/// The plan of the streams named, all selected; `source` holds the manifest keys under test.
fn plan(names: &[&str], source: &[(&str, Value)]) -> ExecutionPlan {
    let (mut manifest, mut pipeline) = documents();
    manifest["streams"] = names.iter().map(|name| stream(name)).collect();
    manifest["check"]["stream_names"] = json!([names[0]]);
    for (key, value) in source {
        manifest[*key] = value.clone();
    }
    pipeline["streams"] = names
        .iter()
        .map(|name| json!({"name": name, "sync_mode": "full_refresh"}))
        .collect();
    compile(&manifest, &pipeline).unwrap()
}

const THREE: [&str; 3] = ["items", "other", "third"];

#[test]
fn the_number_asked_stands_in_place_of_the_manifest_default() {
    let mut plan = plan(&THREE, &[]);
    assert_eq!(plan.concurrency_level, 1);

    let concurrency = plan.set_request_concurrency(2);

    assert_eq!(plan.concurrency_level, 2);
    assert_eq!((concurrency.streams_at_once, concurrency.at_once), (2, 2));
    assert_eq!(concurrency.held(), None);
}

#[test]
fn one_makes_one_request_at_a_time_whatever_the_manifest_says() {
    let mut plan = plan(
        &THREE,
        &[(
            "concurrency_level",
            json!({"type":"ConcurrencyLevel","default_concurrency":3}),
        )],
    );

    let concurrency = plan.set_request_concurrency(1);

    assert_eq!(plan.concurrency_level, 1);
    assert_eq!((concurrency.at_once, concurrency.hold), (1, None));
}

#[test]
fn no_more_requests_are_made_than_there_is_something_to_read_at_once() {
    let concurrency = plan(&THREE, &[]).set_request_concurrency(32);

    assert_eq!((concurrency.streams_at_once, concurrency.at_once), (3, 3));
    assert_eq!(concurrency.hold, None);
}

#[test]
fn the_declared_maximum_is_never_passed_and_the_run_says_so() {
    for (key, value) in [
        (
            "concurrency_level",
            json!({"type":"ConcurrencyLevel","default_concurrency":1,"max_concurrency":2}),
        ),
        ("max_concurrent_async_job_count", json!(2)),
    ] {
        let mut plan = plan(&THREE, &[(key, value)]);

        let concurrency = plan.set_request_concurrency(8);

        assert_eq!(plan.concurrency_level, 2, "{key}");
        assert_eq!(concurrency.hold, Some(ConcurrencyHold::ManifestMaximum));
        assert_eq!(
            concurrency.held().unwrap(),
            "at most 2 requests are made to the source at once: the manifest allows no more"
        );
    }
}

#[test]
fn one_stream_read_by_pages_is_read_in_turn_and_the_run_says_so() {
    let mut plan = plan(&["items"], &[]);

    let concurrency = plan.set_request_concurrency(4);

    assert_eq!(concurrency.at_once, 1);
    assert_eq!(concurrency.hold, Some(ConcurrencyHold::Pages));
    assert_eq!(
        concurrency.held().unwrap(),
        "the source is read one request at a time: the pages of a stream are read one after another"
    );
    // Asking for one at a time is what happens anyway: there is nothing to say.
    assert_eq!(plan.set_request_concurrency(1).held(), None);
}

#[test]
fn the_partitions_of_one_stream_are_read_at_the_number_asked() {
    let (mut manifest, pipeline) = documents();
    manifest["streams"][0]["reader"]["partition_by"] =
        json!({"type":"ListPartitions","values":["a","b","c"],"cursor_field":"region"});
    let mut plan = compile(&manifest, &pipeline).unwrap();

    let concurrency = plan.set_request_concurrency(4);

    assert_eq!(
        (
            concurrency.streams_at_once,
            concurrency.at_once,
            concurrency.hold
        ),
        (1, 4, None)
    );
}

#[test]
fn a_stream_with_more_partitions_at_once_than_there_are_streams_is_read_first() {
    let (mut manifest, mut pipeline) = documents();
    manifest["streams"] = json!([stream("items"), stream("other")]);
    manifest["streams"][0]["reader"]["partition_by"] =
        json!({"type":"ListPartitions","values":["a","b","c"],"cursor_field":"region"});
    manifest["streams"][0]["reader"]["partition_concurrency"] = json!(8);
    pipeline["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    let mut plan = compile(&manifest, &pipeline).unwrap();

    let concurrency = plan.set_request_concurrency(8);

    assert!(plan.partitions_first());
    assert_eq!((concurrency.streams_at_once, concurrency.at_once), (1, 8));
}
