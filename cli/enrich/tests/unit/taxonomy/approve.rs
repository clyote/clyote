use super::written_destination;
use serde_json::json;

/// A backfill stub writes where the stage it backfills writes: the stage's own destination, or
/// the extraction's, under `extract` or at the top.
#[test]
fn the_destination_of_the_stage_comes_before_that_of_the_extraction() {
    let own = json!({"manifest": "local", "config": {"path": "labels"}});
    let extracted = json!({"manifest": "local", "config": {"path": "data"}});
    let document = json!({
        "extract": {"destination": extracted},
        "enrich": {"labels": {"destination": own}, "plain": {}},
    });

    assert_eq!(written_destination(&document, "labels"), Some(&own));
    assert_eq!(written_destination(&document, "plain"), Some(&extracted));
    assert_eq!(
        written_destination(&json!({"destination": extracted}), "plain"),
        Some(&extracted)
    );
    assert_eq!(written_destination(&json!({"extract": {}}), "plain"), None);
}
