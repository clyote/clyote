//! A stage over a date partitioned origin whose records are changed on the way in: the identity
//! of such a view binds how its records were made around the document of its columns, and
//! `clyote enrich run` reads it all the same.

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use fixture::{Memo, Ops, Settings, World, view_rows};
use responder::Script;
use serde_json::json;

#[test]
fn enrich_reads_a_date_partitioned_stream_with_added_fields() {
    let world = World::new("added");
    world.publish_partitioned_origin(
        "origin-1",
        &[
            Memo::stored("r1").started("2026-01-08T10:00:00Z"),
            Memo::stored("r2").started("2026-01-09T10:00:00Z"),
        ],
        json!({"add_fields": {"survey_id": "{{ record['memo_id'] }}"}}),
    );
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-dated", &fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    let pipeline = world.write_pipeline(&settings);

    let (code, result, stderr) = world.run(&pipeline, "dated-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], 2, "{result}");

    let rows = view_rows(
        &world.destination(),
        "surveys-dated--memo_enrichment",
        "memo_enrichment",
    );
    let mut ids: Vec<(&str, &str)> = rows
        .iter()
        .map(|row| {
            (
                row["memo_id"].as_str().unwrap(),
                row["survey_id"].as_str().unwrap(),
            )
        })
        .collect();
    ids.sort_unstable();
    // The survey id is the one `add_fields` wrote, not the one the source sent.
    assert_eq!(ids, [("r1", "r1"), ("r2", "r2")], "{rows:?}");
}
